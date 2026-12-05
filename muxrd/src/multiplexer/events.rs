//! Neutral multiplexer **event** types and the internal broadcast bus.
//!
//! Each backend's event kernel turns what its multiplexer reports into
//! [`MuxEvent`]s on one process-local [`tokio::sync::broadcast`] channel: the
//! herdr kernel ([`herdr::subscribe`](crate::multiplexer::herdr::subscribe))
//! from herdr's JSON-API `events.subscribe` stream, the tmux kernel from its
//! control-mode watchers, the rex kernel from Rex's session events. This is the
//! shared foundation for the push notifier and the agents stream — both are
//! just *consumers* of this same bus.
//!
//! Four event families ride it today: [`AgentStatusChanged`], which a consumer
//! may act on directly because a status is a level, [`PaneClosed`], which tells a
//! consumer to forget a pane, [`LayoutChanged`], which is purely a hint to
//! re-query, and [`MuxEvent::Resynced`], which marks the end of a resync so a
//! consumer mirroring state can re-read it whole. None is guaranteed delivery.
//!
//! Three kernels feed it, all onto the one bus: the herdr kernel above, the
//! tmux kernel ([`tmux::watch`](crate::multiplexer::tmux::watch)) when tmux is
//! served with its watcher on, and the rex kernel (`rex::subscribe`) when rex
//! is served. Their pane numbers overlap (herdr's and rex's registries count
//! from 1, tmux uses its raw `%N`), so every pane-naming event carries an
//! [`EventScope`]: the backend and bare session it belongs to. A consumer keys
//! pane state by scope and pane, never by pane alone.
//!
//! Who publishes what: [`AgentStatusChanged`] and [`PaneClosed`] come from all
//! three. [`LayoutChanged`] comes from herdr (a `layout.updated` hint) and rex
//! (a session's `session_view_changed`, its `workspace_id` carrying the
//! session's uuid). [`MuxEvent::Resynced`] comes from herdr after a
//! post-reconnect resync and from rex after every inventory, the first
//! included. On rex a [`PaneClosed`] also follows an agent record that was
//! cleared while its pane lives on, as well as a closed block or a destroyed
//! session.
//!
//! Consumers: the push notifier ([`notify::sender`](crate::notify::sender)) and
//! the `WatchAgents` stream (`grpc::agent_ops`), each on its own receiver.
//!
//! ## Design notes
//!
//! - The types here are **neutral**: they carry muxrd's own numeric pane ids
//!   (registry-translated from herdr's and rex's opaque `String`s, tmux's own
//!   `%N`) and never leak `herdr::api` or `rex::api` shapes above this seam —
//!   the event-bus analogue of the neutral [`types`](crate::multiplexer::types)
//!   boundary.
//! - The bus is **lossy by design**. Consumers that fall behind receive
//!   [`RecvError::Lagged`](tokio::sync::broadcast::error::RecvError::Lagged) and
//!   must tolerate it (agent status is a level, not an edge — a fresh event or a
//!   post-reconnect resync re-establishes truth). Capacity is
//!   [`EVENT_BUS_CAPACITY`].
//! - Distinct from [`types::MuxEvent`](crate::multiplexer::types::MuxEvent), which
//!   is the *render-stream* event carried inside a live terminal attach. This
//!   `MuxEvent` is the *daemon-side* event bus; the two never mix, so this module
//!   is referenced module-qualified (`events::MuxEvent`) rather than re-exported
//!   flat at the `multiplexer` level.

use std::hash::{Hash, Hasher};

use tokio::sync::broadcast;

use crate::cli::BackendKind;

/// Broadcast-bus capacity. Agent-status transitions are infrequent (human-paced
/// agent activity) and layout changes are paced by the same human hands, so 256
/// buffered events is generous headroom; a consumer that still lags simply
/// observes [`Lagged`](tokio::sync::broadcast::error::RecvError::Lagged) and
/// reconciles from the next event / resync / re-query.
pub const EVENT_BUS_CAPACITY: usize = 256;

pub use crate::multiplexer::types::AgentStatus;

/// Where a pane-naming event comes from: the backend that published it and the
/// bare session name (as `ListSessions` reports it, without the `<backend>:`
/// prefix) the pane belongs to.
///
/// Pane numbers are only unique within one scope: herdr, tmux and rex all
/// number from small integers, and two tmux sessions share one server's `%N`
/// space but own different agent rows. herdr always publishes under its single
/// collapsed session; tmux publishes under the watcher's current session name,
/// so a rename moves later events to the new name; rex publishes under the
/// session's uuid, which a relabel does not change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventScope {
    /// Backend whose event kernel published the event.
    pub backend: BackendKind,
    /// Bare session name the pane belongs to.
    pub session: String,
}

impl EventScope {
    /// A scope for `session` on `backend`.
    pub fn new(backend: BackendKind, session: impl Into<String>) -> Self {
        Self {
            backend,
            session: session.into(),
        }
    }
}

// `BackendKind` is not `Hash`; its discriminant is, and it decides equality of
// the fieldless enum exactly as the derived `PartialEq` does.
impl Hash for EventScope {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(&self.backend).hash(state);
        self.session.hash(state);
    }
}

/// A pane's agent status changed (or, for a post-reconnect resync, its current
/// status was observed). Pane ids are muxrd's neutral `u32` (registry-translated
/// for herdr and rex, tmux's own `%N` for tmux), unique only within
/// [`Self::scope`]; the herdr `workspace_id` is carried raw for downstream
/// routing/labelling, and is empty on tmux and rex, which have no spaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentStatusChanged {
    /// Backend and session the pane belongs to.
    pub scope: EventScope,
    /// Neutral pane id (registry-translated from herdr's opaque `pane_id` or
    /// rex's block id; tmux's own `%N`).
    pub pane: u32,
    /// herdr workspace id (raw opaque string) the pane belongs to; empty on
    /// tmux and rex.
    pub workspace_id: String,
    /// Human-readable workspace label, when known (populated on resync; a pushed
    /// event may omit it).
    pub workspace_name: Option<String>,
    /// The pane's agent status.
    pub status: AgentStatus,
    /// Pane / agent title, when the source carries one.
    pub title: Option<String>,
    /// Agent kind — herdr's canonical `agent` label, else its `display_agent` —
    /// when the source carries either. `None` means "not carried here", not "no
    /// agent": a consumer that needs it re-reads the inventory.
    pub kind: Option<String>,
    /// User-facing agent name, when the source carries one.
    pub name: Option<String>,
    /// Neutral tab id (registry-translated) of the tab holding the pane, when
    /// known: the resync reads it off the pane listing, and a push inherits the
    /// kernel's last observation for that pane.
    pub tab: Option<u64>,
    /// `true` when emitted by the post-reconnect resync (a re-observation of
    /// current state), `false` for a live pushed transition.
    pub synthetic: bool,
}

/// A tab's pane layout changed — panes split, closed, zoomed, focused or
/// resized.
///
/// This is a **hint that something moved**, not a delivery of what it moved to:
/// the bus is lossy and bounded (see [`EVENT_BUS_CAPACITY`]), so a consumer that
/// needs the new structure re-queries the layout rather than reconstructing it
/// from a stream of these. That is also why the event stays this small — there
/// is nothing here to tempt a consumer into trusting it as state.
///
/// Modelled on [`AgentStatusChanged`]: the herdr `workspace_id` is carried raw
/// for routing/labelling (rex puts the session's uuid there), and the tab is
/// muxrd's neutral registry-translated `u64` so no backend's api shape crosses
/// this seam. The herdr and rex kernels publish it and no consumer reads more
/// than its arrival, so it carries no [`EventScope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutChanged {
    /// herdr workspace id (raw opaque string) whose tab changed; on rex, the
    /// session's uuid.
    pub workspace_id: String,
    /// Neutral tab id (registry-translated from herdr's opaque `tab_id`).
    pub tab: u64,
}

/// A pane closed or exited, so any agent it ran is gone with it.
///
/// Published by the herdr event kernel for a pane its registry knows (a pane
/// muxrd never translated has no neutral id to announce and is not published),
/// by the tmux kernel for a pane whose agent row it had published, and by the
/// rex kernel once for a pane whose agent row goes away: its block closed, its
/// session was destroyed, or its agent record was cleared while the pane
/// lives on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaneClosed {
    /// Backend and session the pane belonged to.
    pub scope: EventScope,
    /// Neutral pane id, unique only within [`Self::scope`].
    pub pane: u32,
}

/// A neutral event published on the internal bus.
///
/// An enum so the notifier / agents-screen consumers can grow to further herdr
/// event families (`pane.exited`, `workspace.closed`, …) without a breaking
/// bus-type change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxEvent {
    /// A pane's agent status changed (or was re-observed on resync).
    AgentStatusChanged(AgentStatusChanged),
    /// A tab's pane layout changed. Advisory — see [`LayoutChanged`].
    LayoutChanged(LayoutChanged),
    /// A pane closed or exited. See [`PaneClosed`].
    PaneClosed(PaneClosed),
    /// An event kernel finished a resync: everything it re-observed
    /// (closures, status changes) has been published before this. herdr
    /// publishes it once per post-reconnect resync, successful or not, because
    /// events pushed while the agent-status subscription was down are lost
    /// either way; rex after every inventory, its first included. A consumer
    /// that mirrors state re-reads it whole; one that only reacts to
    /// transitions (the push notifier) ignores it. It names no scope: a
    /// consumer of another backend's scope that re-reads on it merely spends
    /// one read.
    Resynced,
}

/// The producer half of the internal event bus. The event kernel holds one and
/// publishes; consumers obtain a receiver via [`broadcast::Sender::subscribe`].
pub type EventBus = broadcast::Sender<MuxEvent>;

#[cfg(test)]
mod tests {
    use super::*;

    fn herdr() -> EventScope {
        EventScope::new(BackendKind::Herdr, "herdr")
    }

    #[test]
    fn bus_delivers_events_to_subscribers() {
        let (tx, _rx0): (EventBus, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        let mut rx = tx.subscribe();
        let ev = MuxEvent::AgentStatusChanged(AgentStatusChanged {
            scope: herdr(),
            pane: 3,
            workspace_id: "ws-1".into(),
            workspace_name: Some("main".into()),
            status: AgentStatus::Blocked,
            title: Some("claude".into()),
            kind: Some("claude".into()),
            name: None,
            tab: Some(4),
            synthetic: false,
        });
        tx.send(ev.clone()).expect("a subscriber exists");
        assert_eq!(rx.try_recv().expect("one buffered event"), ev);
    }

    #[test]
    fn bus_carries_layout_changes_alongside_agent_status() {
        // The layout hint must ride the SAME bus as agent status — a second
        // channel would give consumers two things to poll.
        let (tx, _rx0): (EventBus, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        let mut rx = tx.subscribe();
        let layout = MuxEvent::LayoutChanged(LayoutChanged {
            workspace_id: "ws-1".into(),
            tab: 7,
        });
        let status = MuxEvent::AgentStatusChanged(AgentStatusChanged {
            scope: herdr(),
            pane: 2,
            workspace_id: "ws-1".into(),
            workspace_name: None,
            status: AgentStatus::Working,
            title: None,
            kind: None,
            name: None,
            tab: None,
            synthetic: false,
        });
        tx.send(layout.clone()).expect("a subscriber exists");
        tx.send(status.clone()).expect("a subscriber exists");
        assert_eq!(rx.try_recv().expect("layout event"), layout);
        assert_eq!(rx.try_recv().expect("status event"), status);
    }

    #[test]
    fn bus_carries_pane_closures_alongside_agent_status() {
        let (tx, _rx0): (EventBus, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        let mut rx = tx.subscribe();
        let closed = MuxEvent::PaneClosed(PaneClosed {
            scope: herdr(),
            pane: 5,
        });
        tx.send(closed.clone()).expect("a subscriber exists");
        assert_eq!(rx.try_recv().expect("closure event"), closed);
    }

    #[test]
    fn bus_carries_the_resync_marker_after_what_the_resync_published() {
        let (tx, _rx0): (EventBus, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        let mut rx = tx.subscribe();
        let closed = MuxEvent::PaneClosed(PaneClosed {
            scope: herdr(),
            pane: 5,
        });
        tx.send(closed.clone()).expect("a subscriber exists");
        tx.send(MuxEvent::Resynced).expect("a subscriber exists");
        assert_eq!(rx.try_recv().expect("closure event"), closed);
        assert_eq!(rx.try_recv().expect("resync marker"), MuxEvent::Resynced);
    }

    #[test]
    fn send_with_no_receivers_is_a_recoverable_error() {
        // The kernel publishes even when no consumer is attached yet (task 05
        // is the first). `send` must simply report "no receivers", never panic.
        let (tx, rx): (EventBus, _) = broadcast::channel(EVENT_BUS_CAPACITY);
        drop(rx);
        let ev = MuxEvent::AgentStatusChanged(AgentStatusChanged {
            scope: herdr(),
            pane: 1,
            workspace_id: "ws".into(),
            workspace_name: None,
            status: AgentStatus::Done,
            title: None,
            kind: None,
            name: None,
            tab: None,
            synthetic: true,
        });
        assert!(tx.send(ev).is_err(), "no receivers → Err, not a panic");
    }

    #[test]
    fn scopes_differ_by_backend_and_by_session() {
        use std::collections::HashSet;
        let scopes = [
            herdr(),
            EventScope::new(BackendKind::Tmux, "herdr"),
            EventScope::new(BackendKind::Tmux, "work"),
        ];
        let distinct: HashSet<EventScope> = scopes.iter().cloned().collect();
        assert_eq!(distinct.len(), 3, "each scope keys apart: {scopes:?}");
        assert!(distinct.contains(&EventScope::new(BackendKind::Tmux, "work")));
    }
}
