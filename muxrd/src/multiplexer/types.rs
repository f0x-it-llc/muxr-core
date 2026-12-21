//! Neutral, backend-agnostic domain types spoken by the [`MuxBackend`] trait
//! (P1.01).
//!
//! **This file is `zellij_utils`-free by contract.** Nothing here may import or
//! name a `zellij_utils` type — only [`super::zellij`] (the `ZellijBackend`)
//! translates between these neutral types and zellij's. A future herdr backend
//! (Phase 2) maps the same neutral types onto its own primitives without any
//! zellij coupling.
//!
//! [`MuxBackend`]: super::MuxBackend

// ─── Re-homed neutral types (already zellij-free) ───────────────────────────────

// `ActionAck` and `ScrollDir` are defined in `crate::actions` but carry NO
// zellij types (`ActionAck` is `{ok, error, info}`; `ScrollDir` is a plain
// fieldless enum). Re-export them here so the trait surface depends on
// `crate::multiplexer` rather than `crate::actions` — the eventual home for a
// backend-neutral vocabulary. (A later phase may physically move the
// definitions here; the re-export keeps P1.01 a pure addition.)
pub use crate::actions::{ActionAck, ScrollDir};

// ─── Pane identity ──────────────────────────────────────────────────────────────

/// Neutral pane identity, mirroring the proto `PaneTarget { pane_id, is_plugin }`
/// wire contract.
///
/// The zellij backend maps this to `zellij_utils::data::PaneId` via
/// `crate::actions::pane_id_from_target(id, is_plugin)` (Terminal vs Plugin); a
/// herdr backend would map its opaque `String` pane ids onto the `u32 ↔ String`
/// space internally. Keeping the trait boundary neutral is what lets a second
/// backend avoid speaking zellij's `PaneId` enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaneRef {
    /// The pane's numeric id (terminal or plugin id, disambiguated by `is_plugin`).
    pub id: u32,
    /// `true` for a plugin pane, `false` for a terminal pane.
    pub is_plugin: bool,
}

impl PaneRef {
    /// Construct a terminal `PaneRef`.
    pub fn terminal(id: u32) -> Self {
        Self {
            id,
            is_plugin: false,
        }
    }

    /// Construct a plugin `PaneRef`.
    pub fn plugin(id: u32) -> Self {
        Self {
            id,
            is_plugin: true,
        }
    }
}

// ─── Resize ─────────────────────────────────────────────────────────────────────

/// Neutral resize magnitude (mirrors the proto `ResizeKind` enum that
/// `grpc/pane_ops.rs` converts into `zellij_utils::data::Resize`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResizeKind {
    Increase,
    Decrease,
}

/// Neutral resize direction (mirrors the proto `ResizeDirection` enum that
/// `grpc/pane_ops.rs` converts into `zellij_utils::data::Direction`). The
/// proto's `UNSPECIFIED` is represented by `Option::None` at the call site (a
/// uniform resize), not a variant here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResizeDir {
    Left,
    Right,
    Up,
    Down,
}

/// Neutral split direction for a new tiled pane (mirrors the proto
/// `SplitDirection` enum). The proto's `UNSPECIFIED` (the backend's own
/// placement) is represented by `Option::None` at the call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitDirection {
    /// The new pane sits to the right of the pane it splits.
    Right,
    /// The new pane sits below the pane it splits.
    Down,
}

// ─── Fullscreen hint ────────────────────────────────────────────────────────────

/// Resolved floating-pane context for a fullscreen toggle, passed to
/// [`MuxSender::toggle_fullscreen`].
///
/// This is the *resolved* context — the relay (P1.03) derives it either from the
/// client-supplied hint or from a live [`PaneFullscreenContext`] query before
/// calling the sender, so the sender itself performs no IPC query. It is the
/// neutral mirror of the relay's `FloatingHint`, plus the tab-level fullscreen
/// flag only the live query can supply.
///
/// [`MuxSender::toggle_fullscreen`]: super::MuxSender::toggle_fullscreen
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullscreenHint {
    /// The target pane is a floating pane.
    pub is_floating: bool,
    /// Floating panes are currently visible in the target's tab.
    pub floating_visible: bool,
    /// The target is the currently-focused, visible floating pane.
    pub is_focused_floating: bool,
    /// The target's tab ALREADY has a fullscreen pane
    /// ([`TabSnapshot::fullscreen_active`], a tab-level flag). The zellij
    /// sender then exits by refocusing the pane it is given and toggling the
    /// relay client's active pane. The relay passes its OWN tracked focused
    /// pane (the fullscreen one) rather than the caller's target: zellij
    /// reports per-pane `is_fullscreen` as a union over clients, so the pane a
    /// caller names may not be the fullscreened one, and focusing a hidden pane
    /// would move the fullscreen onto it. The refocus is kept because the
    /// toggle is a no-op for a client without an active-pane entry. `false`
    /// when unknown (a client-supplied hint carries no tab state).
    pub tab_fullscreen: bool,
    /// The target is ALREADY the relay client's own focused pane (the relay's
    /// tracked focus): the relay is on the target's tab with the target
    /// focused. The fill sequence then sends no focus move before the
    /// coordinates. zellij reports per-pane focus and `is_fullscreen` as a
    /// union over clients, so a caller may name a pane other than the relay's
    /// focus; only when the names agree is the refocus redundant. `false`
    /// keeps the focus move (the target differs, or the relay does not know
    /// its focus). The tiled enter and exit sequences always focus first (the
    /// active-pane toggle needs this client's active-pane entry), and the hide
    /// sequence never moves focus; both ignore the flag.
    pub target_is_relay_focus: bool,
}

/// Live, backend-reported context for a fullscreen toggle on one pane, read by
/// `MuxBackend::pane_fullscreen_context` in a single query.
///
/// The relay resolves it into either a refusal (unknown pane, hidden floating
/// pane, an exit or floating hide whose tab is not — or not known to be — the
/// relay's own tab) or a [`FullscreenHint`]. A backend that cannot report a
/// field leaves it at the permissive value the trait default documents.
///
/// **Which tab the relay is on.** The exit toggle (`ToggleFocusNoUiFullscreen`
/// on an already-fullscreen tab) and the floating hide (`ToggleFloatingPanes`)
/// act on the relay client's ACTIVE tab, not on the named pane's tab, so the
/// relay only applies them when the target's [`Self::tab_id`] is the tab it
/// is itself on. That tab comes from the relay's OWN evidence, never from the
/// backend's union flags: the tab holding its tracked focused pane
/// ([`Self::relay_focus_tab_id`]), else the tab its own last move landed on
/// (the relay's tracked active tab — evidence only after this connection's own
/// move landed). When the backend reports tab ids but the relay has neither,
/// the exit and hide are refused; [`Self::tab_active`] never decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaneFullscreenContext {
    /// The pane exists in the session.
    pub exists: bool,
    /// The pane is a floating pane.
    pub is_floating: bool,
    /// Floating panes are visible in the pane's tab.
    pub floating_visible: bool,
    /// The floating pane holding focus in the pane's tab, if any.
    pub focused_floating: Option<PaneRef>,
    /// The pane's tab already has a fullscreen pane.
    pub tab_fullscreen: bool,
    /// Id of the tab that holds the pane. `None` when the backend reports no
    /// tab ids (herdr, the trait default) — the one case in which the relay
    /// stays permissive about which tab it is on.
    pub tab_id: Option<u64>,
    /// The holding tab's raw `active` flag. zellij reports it as a UNION —
    /// "some attached client has this tab active" — so it says nothing about
    /// THIS relay's tab and never allows an exit or a hide on its own; it is
    /// reported for diagnostics only.
    pub tab_active: bool,
    /// Id of the tab holding the relay's tracked focused pane (the
    /// `relay_focus` passed to the query), when that pane was found. The
    /// relay's own focus is the most direct evidence of which tab IT has
    /// active, since zellij's `active` flag is not per client. `None` when the
    /// relay tracks no focus OR its tracked focus no longer exists; in the
    /// latter case the relay treats its tab as unknown rather than falling
    /// back to an older tracked tab (closing the last pane of a tab moves the
    /// client to another tab).
    pub relay_focus_tab_id: Option<u64>,
}

impl PaneFullscreenContext {
    /// The context of a pane the backend does not report.
    pub fn not_found() -> Self {
        Self {
            exists: false,
            is_floating: false,
            floating_visible: false,
            focused_floating: None,
            tab_fullscreen: false,
            tab_id: None,
            tab_active: false,
            relay_focus_tab_id: None,
        }
    }

    /// Resolve `pane`'s context from a [`LayoutSnapshot`]. The pane is looked
    /// up in every tab; the floating visibility, focused floating pane and
    /// fullscreen flag are then read from the tab that HOLDS it — not from the
    /// tab the snapshot marks active, which zellij reports as a union across
    /// every attached client. `relay_focus` (the relay's tracked focused pane)
    /// is located in the same snapshot to fill [`Self::relay_focus_tab_id`].
    pub fn from_snapshot(
        snapshot: &LayoutSnapshot,
        pane: PaneRef,
        relay_focus: Option<PaneRef>,
    ) -> Self {
        let tab_of = |wanted: PaneRef| {
            snapshot.tabs.iter().find(|tab| {
                tab.panes
                    .iter()
                    .any(|p| p.id == wanted.id && p.is_plugin == wanted.is_plugin)
            })
        };
        let relay_focus_tab_id = relay_focus.and_then(tab_of).map(|tab| tab.tab_id);
        for tab in &snapshot.tabs {
            let Some(target) = tab
                .panes
                .iter()
                .find(|p| p.id == pane.id && p.is_plugin == pane.is_plugin)
            else {
                continue;
            };
            let focused_floating = tab
                .panes
                .iter()
                .find(|p| p.is_floating && p.is_focused)
                .map(|p| PaneRef {
                    id: p.id,
                    is_plugin: p.is_plugin,
                });
            return Self {
                exists: true,
                is_floating: target.is_floating,
                floating_visible: tab.floating_panes_visible,
                focused_floating,
                tab_fullscreen: tab.fullscreen_active,
                tab_id: Some(tab.tab_id),
                tab_active: tab.active,
                relay_focus_tab_id,
            };
        }
        Self::not_found()
    }
}

// ─── Layout snapshot ────────────────────────────────────────────────────────────

/// A neutral snapshot of a session's tab/pane layout.
///
/// Carries EXACTLY the fields `grpc/layout.rs` extracts from zellij's
/// `ListTabsResponse`/`ListPanesResponse` to build the proto `Layout`, so a
/// later switch (P1.02) to building proto from this snapshot is byte-identical.
///
/// **Raw values only.** The per-relay-client B-FOCUS override (`is_focused` /
/// `active`) and the plugin-pane visibility filter remain gRPC-layer concerns —
/// the snapshot reports zellij's raw queried state, including plugin panes
/// (flagged via [`PaneSnapshot::is_plugin`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LayoutSnapshot {
    pub tabs: Vec<TabSnapshot>,
}

/// A neutral snapshot of a single tab and its panes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TabSnapshot {
    /// Stable tab id (`TabInfo.tab_id`). `u64` so it covers both the proto
    /// `tab_id` (`as u32`) and the B-FOCUS `active_tab` comparison (`u64`).
    pub tab_id: u64,
    /// Tab position (`TabInfo.position`).
    pub position: u32,
    /// Tab name.
    pub name: String,
    /// Raw `TabInfo.active` (before any per-relay-client override).
    pub active: bool,
    /// `TabInfo.has_bell_notification`.
    pub has_bell: bool,
    /// `TabInfo.panes_to_hide`.
    pub panes_to_hide: u32,
    /// `TabInfo.is_fullscreen_active`.
    pub fullscreen_active: bool,
    /// `TabInfo.are_floating_panes_visible`.
    pub floating_panes_visible: bool,
    /// Panes belonging to this tab, in `ListPanes` order (plugin panes included).
    pub panes: Vec<PaneSnapshot>,
}

/// A neutral snapshot of a single pane.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PaneSnapshot {
    /// Pane id (`PaneInfo.id`); disambiguated by [`Self::is_plugin`].
    pub id: u32,
    /// Pane title.
    pub title: String,
    /// Raw `PaneInfo.is_focused` (before any per-relay-client override).
    pub is_focused: bool,
    /// `PaneInfo.is_floating`.
    pub is_floating: bool,
    /// `PaneInfo.exited`.
    pub exited: bool,
    /// Foreground command (`PaneListEntry.pane_command`, defaulted to empty).
    pub command: String,
    /// Working directory (`PaneListEntry.pane_cwd`, defaulted to empty).
    pub cwd: String,
    /// `PaneInfo.pane_x`.
    pub x: u32,
    /// `PaneInfo.pane_y`.
    pub y: u32,
    /// `PaneInfo.pane_rows`.
    pub rows: u32,
    /// `PaneInfo.pane_columns`.
    pub cols: u32,
    /// `PaneInfo.is_plugin` — plugin panes are filtered out at the gRPC layer.
    pub is_plugin: bool,
    /// `PaneInfo.is_fullscreen`.
    pub is_fullscreen: bool,
    /// Agent running in this pane, when the backend reports one.
    pub agent: Option<AgentMark>,
}

// ─── Agent vocabulary ───────────────────────────────────────────────────────────

/// High-level agent activity status for a pane. Backend-neutral.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AgentStatus {
    /// No agent, or an agent at rest.
    Idle,
    /// Agent actively producing output.
    Working,
    /// Agent is waiting for user input ("your agent needs you").
    Blocked,
    /// Agent process finished and the pane has not been viewed yet.
    Done,
    /// State could not be classified.
    #[default]
    Unknown,
}

impl AgentStatus {
    /// Attention priority: Blocked 4, Done 3, Working 2, Idle 1, Unknown 0.
    pub fn priority(self) -> u8 {
        match self {
            Self::Blocked => 4,
            Self::Done => 3,
            Self::Working => 2,
            Self::Idle => 1,
            Self::Unknown => 0,
        }
    }
}

/// The agent marker attached to a pane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentMark {
    /// Agent kind identifier (e.g. the agent program's canonical name).
    pub kind: String,
    /// Optional user-facing agent name.
    pub name: Option<String>,
    /// Current activity status.
    pub status: AgentStatus,
    /// Unix second at which muxrd first observed `status`; 0 = not stamped.
    /// Filled by [`crate::multiplexer::AgentSince`], never by a backend.
    pub state_since_unix_s: u64,
}

/// A session-wide, source-neutral snapshot of one agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentSnapshot {
    /// Neutral pane id, the same id [`PaneSnapshot::id`] carries.
    pub pane: u32,
    /// Neutral tab id, the same id [`TabSnapshot::tab_id`] carries.
    pub tab_id: u64,
    /// Space id the agent lives in; empty on a backend without spaces.
    pub space_id: String,
    /// Space display name; empty on a backend without spaces.
    pub space_name: String,
    /// Display name of the containing tab.
    pub tab_name: String,
    /// Agent kind identifier.
    pub kind: String,
    /// Optional user-facing agent name.
    pub name: Option<String>,
    /// Optional human-readable form of the kind.
    pub display_kind: Option<String>,
    /// Current activity status.
    pub status: AgentStatus,
    /// Pane or agent title, when known.
    pub title: Option<String>,
    /// Short summary of the agent's current activity, when known.
    pub summary: Option<String>,
    /// Working directory, when known.
    pub cwd: Option<String>,
    /// Whether the agent's pane is focused.
    pub focused: bool,
    /// Monotonic counter that advances when the agent's state changes.
    pub change_seq: u64,
    /// Monotonic counter of the agent's last completion, when it has one.
    pub completion_seq: Option<u64>,
    /// Unix second at which muxrd first observed `status`; 0 = not stamped.
    /// Filled by [`crate::multiplexer::AgentSince`], never by a backend.
    pub state_since_unix_s: u64,
}

impl AgentSnapshot {
    /// Sort key: `(status priority, change_seq)`; larger sorts first.
    pub fn sort_key(&self) -> (u8, u64) {
        (self.status.priority(), self.change_seq)
    }
}

/// Sort agents descending by [`AgentSnapshot::sort_key`] (stable).
pub fn sort_agents(agents: &mut [AgentSnapshot]) {
    agents.sort_by_key(|a| std::cmp::Reverse(a.sort_key()));
}

/// Maximum number of distinct kinds listed in an [`AgentSummary`].
const SUMMARY_KINDS_CAP: usize = 8;

/// Aggregate counts over a set of agents.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentSummary {
    /// Total agents.
    pub total: u32,
    /// Agents in [`AgentStatus::Blocked`].
    pub blocked: u32,
    /// Agents in [`AgentStatus::Done`].
    pub done: u32,
    /// Agents in [`AgentStatus::Working`].
    pub working: u32,
    /// Agents in [`AgentStatus::Idle`].
    pub idle: u32,
    /// Agents in [`AgentStatus::Unknown`].
    pub unknown: u32,
    /// Distinct kinds in slice order (first occurrence wins), capped at 8.
    pub kinds: Vec<String>,
}

impl From<&[AgentSnapshot]> for AgentSummary {
    fn from(agents: &[AgentSnapshot]) -> Self {
        let mut out = AgentSummary {
            total: agents.len() as u32,
            ..Default::default()
        };
        for a in agents {
            match a.status {
                AgentStatus::Blocked => out.blocked += 1,
                AgentStatus::Done => out.done += 1,
                AgentStatus::Working => out.working += 1,
                AgentStatus::Idle => out.idle += 1,
                AgentStatus::Unknown => out.unknown += 1,
            }
            if out.kinds.len() < SUMMARY_KINDS_CAP && !out.kinds.contains(&a.kind) {
                out.kinds.push(a.kind.clone());
            }
        }
        out
    }
}

// ─── Space snapshot ─────────────────────────────────────────────────────────────

/// A neutral snapshot of one "space" — a switchable in-place sub-navigation unit
/// within a single muxr session.
///
/// Spaces are a herdr-only axis: a herdr daemon is collapsed to ONE muxr session
/// (the `"herdr"` sentinel; see [`HerdrBackend`](super::HerdrBackend)) whose
/// **workspaces** become switchable spaces. zellij has no spaces — its
/// [`MuxBackend::list_spaces`](super::MuxBackend::list_spaces) returns the empty
/// default.
///
/// `id` is the backend's opaque space id (herdr's `workspace_id`); `name` is the
/// display label (herdr's `WorkspaceInfo.label`); `active` reflects the backend's
/// own reported focused/active space (herdr's `WorkspaceInfo.focused`). The
/// *connection's* current space is a per-relay concern marked at the gRPC layer
/// (T03), not here.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpaceSnapshot {
    /// Opaque backend space id (herdr `workspace_id`).
    pub id: String,
    /// Display label.
    pub name: String,
    /// The backend's reported active/focused space.
    pub active: bool,
}

// ─── Unknown-space error ────────────────────────────────────────────────────────

/// Typed error: the space (herdr workspace) named by an explicit `space_id` does
/// **not exist** on the backend.
///
/// Kept distinct from every other backend failure so the gRPC layer can answer a
/// space-scoped read with `not_found` instead of a generic `internal` — an
/// unknown id was previously indistinguishable from a real-but-empty space
/// (`OK` + an empty layout) or from an IPC failure.
///
/// It travels inside an [`anyhow::Error`]; callers test for it with
/// [`UnknownSpace::in_chain`] (which looks through any `.context(…)` layers added
/// on the way up), never by string-matching a message. The `Display` text is for
/// **server logs only** — the client-facing status is deliberately terse (a
/// forwarded error chain leaks the herdr socket path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSpace {
    /// The opaque space id the caller asked for. Already charset- and
    /// length-validated at the gRPC boundary (`grpc::space_ops::validate_space_id`).
    pub space_id: String,
}

impl UnknownSpace {
    /// Build the error for `space_id`.
    pub fn new(space_id: impl Into<String>) -> Self {
        Self {
            space_id: space_id.into(),
        }
    }

    /// Whether `err` **is**, or wraps, an [`UnknownSpace`].
    ///
    /// Walks the whole [`anyhow`] chain so a caller that adds context around the
    /// backend error does not silently downgrade the client's `not_found` to an
    /// `internal`.
    pub fn in_chain(err: &anyhow::Error) -> bool {
        err.chain().any(|cause| cause.is::<Self>())
    }
}

impl std::fmt::Display for UnknownSpace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no such space: '{}'", self.space_id)
    }
}

impl std::error::Error for UnknownSpace {}

// ─── Unknown-session error ──────────────────────────────────────────────────────

/// Typed error: the session named by a session-scoped request does **not exist**
/// on the backend (e.g. any name other than the single `herdr` sentinel on a
/// herdr backend).
///
/// Kept distinct from every other backend failure so the gRPC layer can answer
/// with `not_found` rather than `internal` — naming a session that does not
/// exist is a client error, not a server fault.
///
/// It travels inside an [`anyhow::Error`]; callers test for it with
/// [`UnknownSession::in_chain`] (which looks through any `.context(…)` layers),
/// never by string-matching a message. The `Display` text is for **server logs
/// only**; the client-facing status is deliberately terse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSession {
    /// The session name the caller asked for.
    pub session: String,
}

impl UnknownSession {
    /// Build the error for `session`.
    pub fn new(session: impl Into<String>) -> Self {
        Self {
            session: session.into(),
        }
    }

    /// Whether `err` **is**, or wraps, an [`UnknownSession`].
    ///
    /// Walks the whole [`anyhow`] chain so added context does not silently
    /// downgrade the client's `not_found` to an `internal`.
    pub fn in_chain(err: &anyhow::Error) -> bool {
        err.chain().any(|cause| cause.is::<Self>())
    }
}

impl std::fmt::Display for UnknownSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no such session: '{}'", self.session)
    }
}

impl std::error::Error for UnknownSession {}

// ─── Attach resume hint ─────────────────────────────────────────────────────────

/// A **best-effort** hint naming the view a fresh attach should land on
/// (`AttachReq.resume_*`), so a reconnecting client resumes where it left off
/// instead of snapping to the backend's daemon-global focus.
///
/// Every field is optional, but they are NOT independent: the pane hint is
/// honoured only when the tab hint is also present and the named pane sits in
/// that tab (a pane-only hint is ignored even when it resolves); the tab hint
/// needs no corroboration; the space hint is the durable axis. Resolution falls
/// through pane → tab → space on anything stale, unknown or uncorroborated. An
/// unresolvable hint must NEVER fail the attach — an all-`None` target is
/// exactly today's behavior (the session's currently-focused pane). Read-only
/// attaches drop the entire hint before resolution
/// (`relay::resume_target_for`).
///
/// Spaces/panes/tabs here are addressed with the *neutral* ids the gRPC layer
/// speaks (`SpaceSnapshot::id`, `TabSnapshot::tab_id`, `PaneSnapshot::id`), so
/// the hint round-trips a value the client read from `GetLayout`/`GetSpaces`.
/// Only the herdr backend honours it (see
/// [`MuxBackend::open_attach_with_resume`](super::MuxBackend::open_attach_with_resume)).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeTarget {
    /// Opaque backend space id (herdr `workspace_id`).
    pub space_id: Option<String>,
    /// Neutral tab id, as emitted by [`TabSnapshot::tab_id`].
    pub tab_id: Option<u64>,
    /// Neutral pane id, as emitted by [`PaneSnapshot::id`].
    pub pane_id: Option<u32>,
}

impl ResumeTarget {
    /// `true` when no hint at all was supplied — the caller then gets today's
    /// behavior and the attach reports no resolved view.
    pub fn is_empty(&self) -> bool {
        self.space_id.is_none() && self.tab_id.is_none() && self.pane_id.is_none()
    }
}

/// The view an attach actually landed on, reported back by a backend that
/// resolved a [`ResumeTarget`] (herdr only).
///
/// The relay seeds its per-connection `RelayViewState` from this so the client's
/// very first `GetLayout` — carrying the freshly-minted `connection_id` — gets a
/// truthful B-FOCUS override (the resumed tab/pane) rather than the backend's
/// raw daemon-global focus flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumedView {
    /// The space (herdr workspace) the attach resolved into.
    pub space_id: String,
    /// Neutral tab id of the resolved pane's tab.
    pub tab_id: u64,
    /// The resolved pane.
    pub pane: PaneRef,
}

// ─── Attach-stream messages ─────────────────────────────────────────────────────

/// A neutral message yielded by [`MuxReceiver::recv`] — the backend-agnostic
/// translation of one server-to-client attach-stream message.
///
/// ## Mapping to zellij's `ServerToClientMsg`
///
/// This is a **1:1, stateless** translation (one input message → one output
/// message), which keeps the eventual relay reader (`render_loop`, P1.03) able
/// to preserve its exact per-message cadence (stop-flag checks, tracing):
///
/// - `Render { content }` → [`Render`](Self::Render)
/// - `Log { lines }` → [`Log`](Self::Log) (one log = one payload)
/// - `Exit`/`RenamedSession`/`ConfigFileUpdated`/`SwitchSession` → [`Event`](Self::Event)
/// - everything else (UnblockInputThread, Connected, …) → [`Other`](Self::Other)
///
/// **Note on the QueryLayout reply shape (deviation, flagged):** today the relay
/// captures *two* consecutive `Log` messages (ListTabs JSON then ListPanes JSON)
/// and pairs them in the render thread. A single neutral `Log(String)` per
/// server `Log` preserves that two-message capture exactly while keeping `recv`
/// a pure stateless translation — a buffered `Log { tabs, panes }` variant would
/// force the receiver to be query-state-aware, which it cannot be. The render
/// thread keeps the tabs-then-panes pairing in P1.03.
/// Structured mouse-event kind forwarded over the relay stream.
///
/// Backend-neutral (no zellij/herdr types): the zellij sender maps it to
/// `Action::MouseEvent` (wheel flags), the herdr sender to
/// `ClientInputEvent::Mouse { ClientMouseKind::Scroll* }`. Only wheel events
/// exist today; press/drag variants can be added without breaking either wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MuxMouseKind {
    WheelUp,
    WheelDown,
}

#[derive(Debug, Clone)]
pub enum MuxServerMsg {
    /// A render frame (ANSI viewport bytes).
    Render(Vec<u8>),
    /// One server `Log` payload (joined lines) — a query reply line
    /// (ListTabs/ListPanes JSON) during a relay-routed `QueryLayout`.
    Log(String),
    /// A control/lifecycle event.
    Event(MuxEvent),
    /// A message with no remote-client semantics (drained/ignored by the relay,
    /// preserving today's per-message loop cadence).
    Other,
}

/// A neutral control/lifecycle event, mirroring the `ServerToClientMsg` variants
/// the relay forwards to the client as `ControlEvent`s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxEvent {
    /// The session exited; `reason` is the human-readable exit reason.
    Exit { reason: String },
    /// The session was renamed to `name`.
    RenamedSession { name: String },
    /// The session's config file was updated.
    ConfigUpdated,
    /// The server asked this client to switch to session `name`.
    SwitchSession { name: String },
}

// ─── Pane text ──────────────────────────────────────────────────────────────────

/// The prefix of a pane-text refusal from a backend that cannot read pane text
/// (the [`MuxBackend::pane_text`](super::MuxBackend::pane_text) default).
pub const PANE_TEXT_UNSUPPORTED: &str = "unsupported:";
/// Lines a pane-text read returns when the request asks for 0.
pub const PANE_TEXT_DEFAULT_LINES: u32 = 40;
/// The most lines a pane-text read returns.
pub const PANE_TEXT_MAX_LINES: u32 = 200;
/// The most bytes of one returned line; a longer line is cut on a char boundary.
pub const PANE_TEXT_MAX_LINE_BYTES: usize = 512;

/// One pane's text as a backend read it, before [`bound_pane_text`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PaneTextSnapshot {
    /// The pane's text, top to bottom, lines separated by `\n` (a `\r` before
    /// it is dropped). Plain text is expected; escape sequences are removed
    /// anyway.
    pub text: String,
    /// The pane's width in cells; 0 when unknown.
    pub cols: u32,
    /// The pane's height in cells; 0 when unknown.
    pub rows: u32,
    /// The backend kept only the end of a longer text: lines before `text`
    /// exist that the read left out.
    pub clipped: bool,
}

/// What a backend answered a pane-text read with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaneTextRead {
    /// The pane's text.
    Text(PaneTextSnapshot),
    /// The backend declined, without a transport failure: an unknown pane, a
    /// pane of another session, or (prefix [`PANE_TEXT_UNSUPPORTED`]) a backend
    /// that cannot read pane text at all.
    Refused(String),
}

/// A pane's text after [`bound_pane_text`]: what goes on the wire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundedPaneText {
    /// At most the requested number of lines, each at most
    /// [`PANE_TEXT_MAX_LINE_BYTES`] bytes.
    pub lines: Vec<String>,
    /// Lines were dropped by the line limit, or a line was cut.
    pub truncated: bool,
}

/// The number of lines a request for `max_lines` gets: 0 means
/// [`PANE_TEXT_DEFAULT_LINES`], anything else is clamped to
/// `1..=`[`PANE_TEXT_MAX_LINES`].
pub fn pane_text_line_limit(max_lines: u32) -> usize {
    let lines = if max_lines == 0 {
        PANE_TEXT_DEFAULT_LINES
    } else {
        max_lines.min(PANE_TEXT_MAX_LINES)
    };
    lines as usize
}

/// `line` without escape sequences, control characters and trailing
/// whitespace. A tab is kept.
fn plain_line(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\u{1b}' => match chars.next() {
                // CSI: parameters and intermediates up to a final byte.
                Some('[') => {
                    for c in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&c) {
                            break;
                        }
                    }
                }
                // OSC, DCS, APC, PM, SOS: a string up to BEL or ST.
                Some(']' | 'P' | '_' | '^' | 'X') => {
                    while let Some(c) = chars.next() {
                        if c == '\u{7}' {
                            break;
                        }
                        if c == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                // A two-character escape: drop the ESC and its final.
                _ => {}
            },
            '\t' => out.push('\t'),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out.truncate(out.trim_end().len());
    out
}

/// `line` cut to at most `max` bytes on a char boundary; `true` when cut.
fn cut_line(line: &mut String, max: usize) -> bool {
    if line.len() <= max {
        return false;
    }
    let mut end = max;
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    line.truncate(end);
    true
}

/// Bound a backend's pane text for the wire: plain lines (no escape
/// sequences or control characters, trailing whitespace dropped), trailing
/// blank lines trimmed, then the last [`pane_text_line_limit`]`(max_lines)`
/// lines, each cut to [`PANE_TEXT_MAX_LINE_BYTES`] bytes on a char boundary.
///
/// `truncated` is set when the line limit dropped lines, when a line was cut,
/// and when the backend clipped its read (`snapshot.clipped`) and the answer
/// still has room for more lines than it holds.
pub fn bound_pane_text(snapshot: &PaneTextSnapshot, max_lines: u32) -> BoundedPaneText {
    let limit = pane_text_line_limit(max_lines);
    let mut lines: Vec<&str> = snapshot.text.split('\n').collect();
    while lines.last().is_some_and(|l| plain_line(l).is_empty()) {
        lines.pop();
    }
    let dropped = lines.len() > limit;
    let kept = &lines[lines.len().saturating_sub(limit)..];
    let mut truncated = dropped || (snapshot.clipped && kept.len() < limit);
    let lines = kept
        .iter()
        .map(|l| {
            let mut line = plain_line(l);
            truncated |= cut_line(&mut line, PANE_TEXT_MAX_LINE_BYTES);
            line
        })
        .collect();
    BoundedPaneText { lines, truncated }
}

// ─── Pane streams ───────────────────────────────────────────────────────────────
//
// The neutral side of `WatchPanes`: what the gRPC layer hands a backend
// ([`PaneStreamRequest`]), what a backend yields ([`PaneStreamItem`] over a
// [`PaneStream`]), and the limits every adapter applies. No gRPC type appears
// here, so the herdr and rex adapters are written against this file alone.

/// Panes mirrored when a `WatchPanes` request asks for 0.
pub const PANE_STREAM_DEFAULT_PANES: usize = 8;
/// The most panes one `WatchPanes` stream mirrors; a larger request is clamped.
pub const PANE_STREAM_MAX_PANES: usize = 16;
/// Increment bytes one mirrored pane may forward within one
/// [`PANE_STREAM_BUDGET_WINDOW`] (128 KiB).
///
/// Applied by each adapter, per pane: once a pane's forwarded increments pass
/// the budget inside a window, the adapter drops that pane's queued and further
/// increments for the rest of the window and sends ONE fresh reset seed when the
/// window ends. A [`PaneStream`] channel that is full counts as over budget for
/// the pane whose frame did not fit. herdr's screen diffs stay far below it (the
/// busiest measured pane sent about 14 KB/s); rex forwards every byte a program
/// writes (about 7 MB/s per busy pane), so on rex it is what turns a flood into
/// one seed per window.
pub const PANE_STREAM_BYTE_BUDGET: usize = 128 * 1024;
/// The window [`PANE_STREAM_BYTE_BUDGET`] is counted over.
pub const PANE_STREAM_BUDGET_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);
/// Bound on the channel between an adapter and the gRPC layer. An adapter sends
/// with `try_send`; a full channel is the backpressure signal (see
/// [`PANE_STREAM_BYTE_BUDGET`]).
pub const PANE_STREAM_CHANNEL_BOUND: usize = 64;
/// The most `WatchPanes` streams the server holds at once, opening ones
/// included; the next open answers `RESOURCE_EXHAUSTED`. Each holds a backend
/// thread plus one backend connection (and thread) per mirrored pane, and its
/// open holds a blocking-pool thread, so this bounds all of them.
pub const PANE_STREAM_MAX_STREAMS: usize = 16;
/// The most of those [`PANE_STREAM_MAX_STREAMS`] one session token holds at
/// once, so one token cannot take every slot.
pub const PANE_STREAM_MAX_STREAMS_PER_TOKEN: usize = 4;

/// The number of panes a request for `requested` mirrors: 0 means
/// [`PANE_STREAM_DEFAULT_PANES`], anything else is clamped to
/// `1..=`[`PANE_STREAM_MAX_PANES`].
pub fn pane_stream_cap(requested: u32) -> usize {
    if requested == 0 {
        PANE_STREAM_DEFAULT_PANES
    } else {
        (requested as usize).min(PANE_STREAM_MAX_PANES)
    }
}

/// Which tab a pane stream shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaneStreamTab {
    /// The tab holding the excluded attach's pane, followed as that pane moves
    /// (`WatchPanesReq.tab_id` 0 with an excluded attach, and always for a
    /// read-only credential). While the attach's pane is unknown the stream
    /// mirrors nothing: it never guesses a tab for a viewer.
    FollowAttach,
    /// The session's active tab as the backend reports it, followed as it
    /// changes (`tab_id` 0 with no excluded attach; read-write only).
    Active,
    /// This tab only (`tab_id` non-zero; read-write only). A tab id the session
    /// does not hold, or a tab that has closed, is refused at open
    /// ([`PaneStreamError::UnknownTab`]); a tab that closes later ends the
    /// stream (the adapter drops its sender).
    Fixed(u64),
}

/// The caller's own attach, whose pane a pane stream leaves out.
///
/// The gRPC layer resolved `WatchPanesReq.exclude_connection_id` to a live
/// attach of the same credential on the same session. `pane` carries the pane
/// that attach shows (`None` while unknown) and changes whenever the attach is
/// re-pointed (a focus, tab or space move, or a create that followed the new
/// pane). When the attach ends, the sender side is dropped: `changed()` then
/// returns `Err`, and the gRPC layer ends the stream.
#[derive(Debug, Clone)]
pub struct ExcludedAttach {
    /// The pane the attach shows; `None` while unknown.
    pub pane: tokio::sync::watch::Receiver<Option<PaneRef>>,
}

/// Everything a backend is handed for one pane stream.
#[derive(Debug, Clone)]
pub struct PaneStreamRequest {
    /// The bare session name (what every other backend method takes).
    pub session: String,
    /// Which tab to show.
    pub tab: PaneStreamTab,
    /// How many panes to mirror, already clamped by [`pane_stream_cap`].
    pub max_panes: usize,
    /// The caller's attach, whose pane is listed but never mirrored. `None`
    /// for a read-write caller that named none.
    pub exclude: Option<ExcludedAttach>,
    /// The credential is read-only. The gRPC layer already pinned the tab
    /// ([`PaneStreamTab::FollowAttach`]); an adapter opens every observer
    /// read-only whatever this says, and never takes ownership, resizes or
    /// moves focus.
    pub read_only: bool,
}

/// A grid size in cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaneGrid {
    pub cols: u32,
    pub rows: u32,
}

/// The shown tab's layout. Revisions are stamped by the gRPC layer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PaneStreamLayout {
    /// The tab shown (the neutral id [`TabSnapshot::tab_id`] carries).
    pub tab_id: u64,
    /// The tab's area in cells, the space the pane rects divide.
    pub area: Option<PaneGrid>,
    /// Every pane of the tab, the excluded one included, in layout order.
    pub panes: Vec<PaneSnapshot>,
    /// The tab's focused pane, when the backend reports one.
    pub focused_pane_id: Option<u32>,
    /// Listed panes that get no render because they are over the cap.
    pub unmirrored_pane_ids: Vec<u32>,
}

/// Render bytes of one mirrored pane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaneStreamRender {
    /// The pane, as listed in the last [`PaneStreamItem::Layout`].
    pub pane_id: u32,
    /// Raw ANSI bytes for the pane's own grid.
    pub data: Vec<u8>,
    /// `Some(grid)`: a full seed replacing the pane's state, rendered for
    /// `grid`. `None`: an increment on the last seed. Every seed is produced by
    /// muxrd: after a pane's grid size changes the adapter sends a seed at the
    /// new size, because neither backend reseeds an observer on its own.
    pub seed: Option<PaneGrid>,
}

/// One item of a [`PaneStream`].
#[derive(Debug)]
pub enum PaneStreamItem {
    /// The tab's layout: sent first, then on every layout or focus change and
    /// whenever the excluded attach's pane moves. Precedes any render for the
    /// panes it lists.
    Layout(PaneStreamLayout),
    /// Render bytes of one mirrored pane. A pane's first render after a layout
    /// that newly mirrors it is a seed.
    Render(PaneStreamRender),
    /// A mirrored pane's render stream ended (the pane closed, or it left the
    /// mirror set). Other panes keep streaming.
    Gone { pane_id: u32 },
    /// The stream cannot continue; nothing follows it.
    Failed(PaneStreamError),
}

/// Why a pane stream cannot start or continue.
#[derive(Debug)]
pub enum PaneStreamError {
    /// This backend has no pane streams (zellij, tmux): `UNIMPLEMENTED`.
    Unsupported(String),
    /// The backend could serve pane streams but this server's peer cannot (a
    /// herdr without wire protocol 22 or `pane.layout`): `FAILED_PRECONDITION`
    /// with the reason.
    Unavailable(String),
    /// The fixed tab asked for ([`PaneStreamTab::Fixed`]) is not one of the
    /// session's, or has closed: `NOT_FOUND` naming the tab, so a client that
    /// raced `GetLayout` against a closing tab can tell it from a failure.
    UnknownTab(u64),
    /// Anything else: an unknown session ([`UnknownSession`] in the chain →
    /// `NOT_FOUND`) or a backend failure (`INTERNAL`, cause logged).
    Failed(anyhow::Error),
}

impl std::fmt::Display for PaneStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(why) => write!(f, "pane streams unsupported: {why}"),
            Self::Unavailable(why) => write!(f, "pane streams unavailable: {why}"),
            Self::UnknownTab(tab_id) => write!(f, "no tab {tab_id} in this session"),
            Self::Failed(e) => write!(f, "pane stream failed: {e:#}"),
        }
    }
}

impl std::error::Error for PaneStreamError {}

/// The receiving end of a pane stream, held by the gRPC layer.
///
/// **Dropping it is the cancel signal.** The adapter's sender then reports
/// closed (`is_closed()`, `closed().await`, or a failing `try_send`), and the
/// adapter must close every observer it opened for the stream. An adapter whose
/// panes are idle must still notice: it watches `closed()` rather than waiting
/// for its next send to fail.
#[derive(Debug)]
pub struct PaneStream {
    rx: tokio::sync::mpsc::Receiver<PaneStreamItem>,
    reseeds: ReseedRequests,
}

impl PaneStream {
    /// The next item; `None` once the adapter dropped its sender (the stream
    /// ended without an error).
    pub async fn recv(&mut self) -> Option<PaneStreamItem> {
        self.rx.recv().await
    }

    /// Ask the adapter for a fresh seed of `pane_id`. The gRPC layer calls it
    /// when it dropped a render of that pane (the pane was the excluded
    /// attach's when the render was taken): the client is then missing bytes,
    /// so no increment of the pane may reach it before a new seed, and the
    /// adapter must send one even when the pane is quiet. Never blocks.
    pub fn request_reseed(&self, pane_id: u32) {
        self.reseeds.request(pane_id);
    }
}

/// The adapter's end of [`PaneStream::request_reseed`]: the panes the gRPC
/// layer wants a fresh seed for. An adapter takes them as it goes and, for
/// each pane it still mirrors, sends a seed before any further increment.
/// A pane it no longer mirrors needs nothing: its next mirror starts with a
/// seed anyway.
#[derive(Debug, Clone, Default)]
pub struct ReseedRequests {
    panes: std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<u32>>>,
}

impl ReseedRequests {
    fn request(&self, pane_id: u32) {
        self.lock().insert(pane_id);
    }

    /// The panes asked for since the last call, in id order; clears them.
    pub fn take(&self) -> Vec<u32> {
        std::mem::take(&mut *self.lock()).into_iter().collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeSet<u32>> {
        self.panes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A new pane-stream channel of [`PANE_STREAM_CHANNEL_BOUND`] items: the
/// adapter keeps the sender and the [`ReseedRequests`], the backend entry
/// returns the [`PaneStream`].
pub fn pane_stream_channel() -> (
    tokio::sync::mpsc::Sender<PaneStreamItem>,
    PaneStream,
    ReseedRequests,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(PANE_STREAM_CHANNEL_BOUND);
    let reseeds = ReseedRequests::default();
    (
        tx,
        PaneStream {
            rx,
            reseeds: reseeds.clone(),
        },
        reseeds,
    )
}

/// Which listed panes a pane stream mirrors.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MirrorSelection {
    /// Panes that get renders, in layout order.
    pub mirrored: Vec<u32>,
    /// Panes over the cap ([`PaneStreamLayout::unmirrored_pane_ids`]).
    pub unmirrored: Vec<u32>,
}

/// The one mirror policy both adapters apply: in layout order, plugin panes and
/// the excluded pane are skipped, the first `cap` of the rest are mirrored and
/// the others are listed as unmirrored.
pub fn select_mirrored_panes(
    panes: &[PaneSnapshot],
    excluded: Option<PaneRef>,
    cap: usize,
) -> MirrorSelection {
    let mut selection = MirrorSelection::default();
    for pane in panes.iter().filter(|p| !p.is_plugin) {
        if excluded.is_some_and(|e| !e.is_plugin && e.id == pane.id) {
            continue;
        }
        if selection.mirrored.len() < cap {
            selection.mirrored.push(pane.id);
        } else {
            selection.unmirrored.push(pane.id);
        }
    }
    selection
}

// ─── Tests ──────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pane_ref_constructors_set_is_plugin() {
        assert_eq!(
            PaneRef::terminal(7),
            PaneRef {
                id: 7,
                is_plugin: false
            }
        );
        assert_eq!(
            PaneRef::plugin(9),
            PaneRef {
                id: 9,
                is_plugin: true
            }
        );
    }

    #[test]
    fn action_ack_passthrough_is_the_same_type() {
        // Re-exported, not redefined: constructing via the multiplexer path and
        // the actions path yields the identical type.
        let a: ActionAck = ActionAck {
            ok: true,
            error: None,
            info: Some("terminal_3".into()),
        };
        let b: crate::actions::ActionAck = a.clone();
        assert_eq!(a.ok, b.ok);
        assert_eq!(a.info, b.info);
    }

    #[test]
    fn scroll_dir_is_re_exported() {
        // Compiles iff the re-export points at the same enum.
        let _d: ScrollDir = crate::actions::ScrollDir::HalfPageUp;
    }

    #[test]
    fn layout_snapshot_round_trips_through_clone_eq() {
        let snap = LayoutSnapshot {
            tabs: vec![TabSnapshot {
                tab_id: 1,
                position: 0,
                name: "main".into(),
                active: true,
                has_bell: false,
                panes_to_hide: 0,
                fullscreen_active: false,
                floating_panes_visible: false,
                panes: vec![PaneSnapshot {
                    id: 3,
                    title: "zsh".into(),
                    is_focused: true,
                    is_floating: false,
                    exited: false,
                    command: "zsh".into(),
                    cwd: "/home".into(),
                    x: 0,
                    y: 0,
                    rows: 24,
                    cols: 80,
                    is_plugin: false,
                    is_fullscreen: false,
                    agent: None,
                }],
            }],
        };
        assert_eq!(snap, snap.clone());
    }

    fn agent(kind: &str, status: AgentStatus, change_seq: u64) -> AgentSnapshot {
        AgentSnapshot {
            pane: 1,
            tab_id: 1,
            space_id: String::new(),
            space_name: String::new(),
            tab_name: String::new(),
            kind: kind.to_string(),
            name: None,
            display_kind: None,
            status,
            title: None,
            summary: None,
            cwd: None,
            focused: false,
            change_seq,
            completion_seq: None,
            state_since_unix_s: 0,
        }
    }

    #[test]
    fn agent_status_priority_order() {
        use AgentStatus::*;
        assert!(Blocked.priority() > Done.priority());
        assert!(Done.priority() > Working.priority());
        assert!(Working.priority() > Idle.priority());
        assert!(Idle.priority() > Unknown.priority());
        assert_eq!(AgentStatus::default(), Unknown);
    }

    #[test]
    fn sort_agents_blocked_first_then_newest() {
        let mut v = vec![
            agent("a", AgentStatus::Working, 9),
            agent("b", AgentStatus::Blocked, 1),
            agent("c", AgentStatus::Blocked, 5),
            agent("d", AgentStatus::Idle, 20),
        ];
        sort_agents(&mut v);
        let kinds: Vec<_> = v.iter().map(|a| a.kind.as_str()).collect();
        assert_eq!(kinds, ["c", "b", "a", "d"]);
    }

    #[test]
    fn agent_summary_counts_and_kinds() {
        let mut v = vec![
            agent("x", AgentStatus::Idle, 1),
            agent("y", AgentStatus::Blocked, 2),
            agent("x", AgentStatus::Working, 3),
            agent("z", AgentStatus::Done, 4),
            agent("y", AgentStatus::Unknown, 5),
        ];
        sort_agents(&mut v);
        let s = AgentSummary::from(v.as_slice());
        assert_eq!(
            (s.total, s.blocked, s.done, s.working, s.idle, s.unknown),
            (5, 1, 1, 1, 1, 1)
        );
        assert_eq!(s.kinds, ["y", "z", "x"]);
    }

    #[test]
    fn agent_summary_caps_kinds() {
        let v: Vec<_> = (0..12)
            .map(|i| agent(&format!("k{i}"), AgentStatus::Idle, i))
            .collect();
        assert_eq!(AgentSummary::from(v.as_slice()).kinds.len(), 8);
    }

    #[test]
    fn pane_snapshot_agent_defaults_none() {
        assert!(PaneSnapshot::default().agent.is_none());
    }

    fn text(text: &str) -> PaneTextSnapshot {
        PaneTextSnapshot {
            text: text.to_owned(),
            ..PaneTextSnapshot::default()
        }
    }

    #[test]
    fn pane_text_line_limit_defaults_and_clamps() {
        assert_eq!(pane_text_line_limit(0), 40);
        assert_eq!(pane_text_line_limit(1), 1);
        assert_eq!(pane_text_line_limit(200), 200);
        assert_eq!(pane_text_line_limit(201), 200);
        assert_eq!(pane_text_line_limit(u32::MAX), 200);
    }

    #[test]
    fn pane_text_keeps_the_last_lines_and_trims_trailing_blanks() {
        let numbered: String = (1..=50).map(|i| format!("line {i}\n")).collect();
        let bounded = bound_pane_text(&text(&format!("{numbered}\n   \n\n")), 0);
        assert_eq!(bounded.lines.len(), 40);
        assert_eq!(bounded.lines.first().unwrap(), "line 11");
        assert_eq!(bounded.lines.last().unwrap(), "line 50");
        assert!(bounded.truncated);

        let bounded = bound_pane_text(&text("a\nb\n\n"), 10);
        assert_eq!(bounded.lines, ["a", "b"]);
        assert!(!bounded.truncated);
    }

    #[test]
    fn pane_text_cuts_a_long_line_on_a_char_boundary() {
        // 511 ASCII bytes then a 3-byte char: the cut lands before the char.
        let long = format!("{}€tail", "x".repeat(511));
        let bounded = bound_pane_text(&text(&long), 5);
        assert_eq!(bounded.lines.len(), 1);
        assert_eq!(bounded.lines[0], "x".repeat(511));
        assert!(bounded.truncated);

        let exact = "y".repeat(512);
        let bounded = bound_pane_text(&text(&exact), 5);
        assert_eq!(bounded.lines[0], exact);
        assert!(!bounded.truncated);
    }

    #[test]
    fn pane_text_strips_escapes_and_control_characters() {
        let raw = "\u{1b}[31mred\u{1b}[0m\r\n\u{1b}]0;title\u{7}after\u{0}\tcol \n\u{1b}]8;;x\u{1b}\\link";
        let bounded = bound_pane_text(&text(raw), 0);
        assert_eq!(bounded.lines, ["red", "after\tcol", "link"]);
    }

    #[test]
    fn pane_text_reports_a_clipped_read_only_when_lines_are_missing() {
        let clipped = PaneTextSnapshot {
            text: "a\nb".to_owned(),
            clipped: true,
            ..PaneTextSnapshot::default()
        };
        assert!(bound_pane_text(&clipped, 10).truncated);
        assert!(!bound_pane_text(&clipped, 2).truncated);
    }

    #[test]
    fn pane_text_of_an_empty_pane_is_no_lines() {
        let bounded = bound_pane_text(&text("\n\n  \n"), 0);
        assert!(bounded.lines.is_empty());
        assert!(!bounded.truncated);
    }

    // ── Pane streams ─────────────────────────────────────────────────────────

    #[test]
    fn pane_stream_cap_defaults_to_8_and_clamps_to_16() {
        assert_eq!(pane_stream_cap(0), 8);
        assert_eq!(pane_stream_cap(1), 1);
        assert_eq!(pane_stream_cap(16), 16);
        assert_eq!(pane_stream_cap(17), 16);
        assert_eq!(pane_stream_cap(u32::MAX), 16);
    }

    fn panes(ids: &[(u32, bool)]) -> Vec<PaneSnapshot> {
        ids.iter()
            .map(|&(id, is_plugin)| PaneSnapshot {
                id,
                is_plugin,
                ..PaneSnapshot::default()
            })
            .collect()
    }

    #[test]
    fn mirror_selection_skips_the_excluded_pane_and_plugins_then_caps_in_order() {
        let listed = panes(&[(1, false), (2, false), (9, true), (3, false), (4, false)]);
        let selection = select_mirrored_panes(&listed, Some(PaneRef::terminal(2)), 2);
        assert_eq!(selection.mirrored, [1, 3]);
        assert_eq!(selection.unmirrored, [4]);
    }

    #[test]
    fn mirror_selection_without_an_exclusion_mirrors_up_to_the_cap() {
        let listed = panes(&[(1, false), (2, false)]);
        let selection = select_mirrored_panes(&listed, None, 8);
        assert_eq!(selection.mirrored, [1, 2]);
        assert!(selection.unmirrored.is_empty());
        // A plugin ref with a terminal's id excludes nothing.
        let selection = select_mirrored_panes(&listed, Some(PaneRef::plugin(1)), 8);
        assert_eq!(selection.mirrored, [1, 2]);
    }

    #[tokio::test]
    async fn dropping_a_pane_stream_closes_the_adapter_side() {
        let (tx, stream, _reseeds) = pane_stream_channel();
        assert!(!tx.is_closed());
        drop(stream);
        assert!(tx.is_closed());
        tx.closed().await;
        assert!(tx.try_send(PaneStreamItem::Gone { pane_id: 1 }).is_err());
    }

    /// A reseed request reaches the adapter's end once per pane, in id order,
    /// and is consumed by the take.
    #[test]
    fn reseed_requests_reach_the_adapter_once_per_pane() {
        let (_tx, stream, reseeds) = pane_stream_channel();
        assert!(reseeds.take().is_empty());
        stream.request_reseed(7);
        stream.request_reseed(3);
        stream.request_reseed(7);
        assert_eq!(reseeds.take(), [3, 7]);
        assert!(reseeds.take().is_empty());
    }

    #[test]
    fn an_unknown_tab_names_the_tab() {
        assert_eq!(
            PaneStreamError::UnknownTab(42).to_string(),
            "no tab 42 in this session"
        );
    }
}
