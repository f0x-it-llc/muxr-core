//! Per-pane agent state shared by the tmux watcher, the rex event kernel and the backends.
//!
//! Rows are keyed by the neutral `u32` pane id. Every change is stamped with a
//! monotonic sequence number so readers can order updates and tell a fresh
//! completion from one already seen.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::multiplexer::events::EventScope;
use crate::multiplexer::types::{AgentMark, AgentSnapshot, AgentStatus, LayoutSnapshot};

/// One pane's agent record.
#[derive(Debug, Clone)]
pub struct AgentRow {
    pub status: AgentStatus,
    pub kind: String,
    pub display_kind: Option<String>,
    pub title: Option<String>,
    pub summary: Option<String>,
    pub tab_id: u64,
    pub tab_name: String,
    /// Sequence of the last change; stamped by [`AgentState::set_pane`].
    pub change_seq: u64,
    /// Sequence at which the status last became `Done`.
    pub completion_seq: Option<u64>,
    pub last_output: Option<Instant>,
    pub session: String,
}

#[derive(Debug, Default)]
struct Inner {
    rows: HashMap<u32, AgentRow>,
    seq: u64,
}

/// Thread-safe table of agent rows plus the sequence counter.
#[derive(Debug, Default)]
pub struct AgentState {
    inner: Mutex<Inner>,
}

impl AgentState {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Store `row` for `pane`, stamping the next `change_seq` (returned).
    ///
    /// `completion_seq` is set to the new sequence when the status becomes
    /// `Done` from anything else, kept while it stays `Done`, and cleared
    /// otherwise. `last_output` carries over from the previous row when the
    /// new one has none.
    pub fn set_pane(&self, pane: u32, mut row: AgentRow) -> u64 {
        let mut inner = self.lock();
        inner.seq += 1;
        let seq = inner.seq;
        row.change_seq = seq;
        let previous = inner.rows.get(&pane);
        row.completion_seq = if row.status == AgentStatus::Done {
            match previous {
                Some(prev) if prev.status == AgentStatus::Done => prev.completion_seq.or(Some(seq)),
                _ => Some(seq),
            }
        } else {
            None
        };
        if row.last_output.is_none() {
            row.last_output = previous.and_then(|p| p.last_output);
        }
        inner.rows.insert(pane, row);
        seq
    }

    /// Record output activity for `pane`; ignored when the pane has no row.
    pub fn touch_output(&self, pane: u32, at: Instant) {
        if let Some(row) = self.lock().rows.get_mut(&pane) {
            row.last_output = Some(at);
        }
    }

    /// Drop `pane`; true when it had a row.
    pub fn remove_pane(&self, pane: u32) -> bool {
        self.lock().rows.remove(&pane).is_some()
    }

    /// Drop every row of `session`, returning the removed pane ids (sorted).
    pub fn remove_session(&self, session: &str) -> Vec<u32> {
        let mut inner = self.lock();
        let mut removed: Vec<u32> = inner
            .rows
            .iter()
            .filter(|(_, row)| row.session == session)
            .map(|(pane, _)| *pane)
            .collect();
        removed.sort_unstable();
        for pane in &removed {
            inner.rows.remove(pane);
        }
        removed
    }

    /// Every row of `session`, sorted by pane id.
    pub fn rows_for_session(&self, session: &str) -> Vec<(u32, AgentRow)> {
        let mut rows: Vec<(u32, AgentRow)> = self
            .lock()
            .rows
            .iter()
            .filter(|(_, row)| row.session == session)
            .map(|(pane, row)| (*pane, row.clone()))
            .collect();
        rows.sort_by_key(|(pane, _)| *pane);
        rows
    }

    /// The agent mark for `pane`, if it has a row.
    pub fn mark(&self, pane: u32) -> Option<AgentMark> {
        self.lock().rows.get(&pane).map(|row| AgentMark {
            kind: row.kind.clone(),
            name: row.display_kind.clone(),
            status: row.status,
            state_since_unix_s: 0,
        })
    }
}

/// A source of the current wall-clock Unix second. Injected so tests never sleep.
pub type WallClock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The current Unix second, 0 if the system clock is before the epoch.
pub fn unix_now_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The wire's "unknown" time-in-state value (`state_since_unix_s` is 0 when
/// unknown; see `muxrd/proto/README.md`, Time in state).
const UNKNOWN_SINCE: u64 = 0;

/// What was last observed for one agent.
#[derive(Debug, Clone)]
struct Seen {
    kind: String,
    status: AgentStatus,
    since: u64,
    /// Write sequence at which this entry was last stored; see [`Table::seq`].
    at: u64,
}

#[derive(Debug, Default)]
struct Table {
    map: HashMap<(EventScope, u32), Seen>,
    /// Write counter, bumped under the lock on every stored entry. It orders
    /// observations against reads without comparing clocks, so two instants
    /// that collide (macOS `SystemTime` nanoseconds can) never confuse it.
    /// A read's token is the counter when it started; an entry with
    /// `at > token` was stored after the read began, `at <= token` before it
    /// (equal means the write happened first, so the read supersedes it).
    seq: u64,
}

/// Wall-clock stamps of when each agent entered its current status.
///
/// The one place every surface (`ListAgents`, `WatchAgents`, `GetLayout` pane
/// marks) takes the stamp from, so they cannot disagree. The value is "since
/// muxrd saw it": an agent first observed at startup or on a backend's first
/// poll is stamped at that observation. The stamp moves only when the status
/// (or the agent's kind) changes, and an agent that left the inventory and
/// came back is stamped afresh.
///
/// A read that was already in flight when a newer observation was stored may
/// carry a status older than that observation; it never replaces the entry
/// (see [`AgentSince::begin_read`]), so the stamp changes only when the status
/// is seen to change in time order.
pub struct AgentSince {
    clock: WallClock,
    seen: Mutex<Table>,
}

impl std::fmt::Debug for AgentSince {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentSince").finish_non_exhaustive()
    }
}

impl Default for AgentSince {
    fn default() -> Self {
        Self::with_clock(Arc::new(unix_now_s))
    }
}

impl AgentSince {
    pub fn new() -> Self {
        Self::default()
    }

    /// A tracker reading time from `clock`.
    pub fn with_clock(clock: WallClock) -> Self {
        Self {
            clock,
            seen: Mutex::new(Table::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Mark the start of a backend read. Call it BEFORE reading and pass the
    /// token to [`Self::stamp_agents_read`] with the result: observations stored
    /// after this call are newer than what the read reports and are kept.
    pub fn begin_read(&self) -> u64 {
        self.lock().seq
    }

    /// `read_token` is `Some` for a backend read that started at that token.
    /// An entry stored after that token is newer than the read: when the read
    /// reports the same status and kind the entry's stamp stands; when it
    /// reports another one the read is superseded, so the row gets the unknown
    /// stamp (0) instead of pairing its old status with the newer stamp. The
    /// stored entry is left as it is.
    fn observe_in(
        &self,
        table: &mut Table,
        scope: &EventScope,
        pane: u32,
        kind: &str,
        status: AgentStatus,
        read_token: Option<u64>,
    ) -> u64 {
        let key = (scope.clone(), pane);
        match table.map.get(&key) {
            Some(seen) if seen.status == status && seen.kind == kind => seen.since,
            Some(seen) if read_token.is_some_and(|token| seen.at > token) => UNKNOWN_SINCE,
            _ => {
                let since = (self.clock)();
                table.seq += 1;
                let at = table.seq;
                table.map.insert(
                    key,
                    Seen {
                        kind: kind.to_owned(),
                        status,
                        since,
                        at,
                    },
                );
                since
            }
        }
    }

    /// Record that `pane` in `scope` is an agent of `kind` in `status` and
    /// return its stamp.
    pub fn observe(&self, scope: &EventScope, pane: u32, kind: &str, status: AgentStatus) -> u64 {
        self.observe_in(&mut self.lock(), scope, pane, kind, status, None)
    }

    /// Stamp a session's whole inventory, read just now. Agents of `scope`
    /// missing from `agents` are forgotten, so one that returns is stamped
    /// afresh.
    pub fn stamp_agents(&self, scope: &EventScope, agents: &mut [AgentSnapshot]) {
        let token = self.begin_read();
        self.stamp_agents_read(scope, agents, token);
    }

    /// [`Self::stamp_agents`] for a read that began at `read_token` (from
    /// [`Self::begin_read`]). An agent observed after that moment with the
    /// status the read reports keeps its stamp; one observed with another
    /// status gets the unknown stamp (0) for this read, and the stored entry
    /// stands. An agent is not forgotten for being absent from a read that may
    /// predate it.
    pub fn stamp_agents_read(
        &self,
        scope: &EventScope,
        agents: &mut [AgentSnapshot],
        read_token: u64,
    ) {
        let mut table = self.lock();
        for agent in agents.iter_mut() {
            agent.state_since_unix_s = self.observe_in(
                &mut table,
                scope,
                agent.pane,
                &agent.kind,
                agent.status,
                Some(read_token),
            );
        }
        let present: std::collections::HashSet<u32> = agents.iter().map(|a| a.pane).collect();
        table
            .map
            .retain(|(s, pane), seen| s != scope || present.contains(pane) || seen.at > read_token);
    }

    /// Stamp the agent marks of a layout snapshot, read just now. Never
    /// forgets anything: a layout may cover only part of the session.
    pub fn stamp_layout(&self, scope: &EventScope, layout: &mut LayoutSnapshot) {
        let token = self.begin_read();
        self.stamp_layout_read(scope, layout, token);
    }

    /// [`Self::stamp_layout`] for a layout read that began at `read_token`
    /// (from [`Self::begin_read`]): a mark observed after that moment keeps
    /// its stamp when the read reports the same status, and gets the unknown
    /// stamp (0) when the read reports another one.
    pub fn stamp_layout_read(
        &self,
        scope: &EventScope,
        layout: &mut LayoutSnapshot,
        read_token: u64,
    ) {
        let mut table = self.lock();
        for pane in layout.tabs.iter_mut().flat_map(|t| t.panes.iter_mut()) {
            if let Some(mark) = pane.agent.as_mut() {
                mark.state_since_unix_s = self.observe_in(
                    &mut table,
                    scope,
                    pane.id,
                    &mark.kind,
                    mark.status,
                    Some(read_token),
                );
            }
        }
    }

    /// Forget one pane's agent (it closed).
    pub fn forget(&self, scope: &EventScope, pane: u32) {
        self.lock().map.remove(&(scope.clone(), pane));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(session: &str, status: AgentStatus) -> AgentRow {
        AgentRow {
            status,
            kind: "claude".into(),
            display_kind: Some("Claude".into()),
            title: None,
            summary: None,
            tab_id: 1,
            tab_name: "main".into(),
            change_seq: 0,
            completion_seq: None,
            last_output: None,
            session: session.into(),
        }
    }

    use std::sync::atomic::{AtomicU64, Ordering};

    fn fake_clock() -> (Arc<AtomicU64>, AgentSince) {
        let now = Arc::new(AtomicU64::new(1000));
        let c = Arc::clone(&now);
        let since = AgentSince::with_clock(Arc::new(move || c.load(Ordering::SeqCst)));
        (now, since)
    }

    fn snap(pane: u32, status: AgentStatus) -> AgentSnapshot {
        AgentSnapshot {
            pane,
            tab_id: 1,
            space_id: String::new(),
            space_name: String::new(),
            tab_name: "t".into(),
            kind: "claude".into(),
            name: None,
            display_kind: None,
            status,
            title: None,
            summary: None,
            cwd: None,
            focused: false,
            change_seq: 0,
            completion_seq: None,
            state_since_unix_s: 0,
        }
    }

    fn scope() -> EventScope {
        EventScope::new(crate::cli::BackendKind::Tmux, "work")
    }

    #[test]
    fn since_moves_only_when_the_status_changes() {
        let (now, since) = fake_clock();
        let mut list = vec![snap(1, AgentStatus::Working)];
        since.stamp_agents(&scope(), &mut list);
        assert_eq!(list[0].state_since_unix_s, 1000);
        now.store(1050, Ordering::SeqCst);
        let mut again = vec![snap(1, AgentStatus::Working)];
        again[0].title = Some("new title".into());
        again[0].summary = Some("new summary".into());
        again[0].change_seq = 9;
        since.stamp_agents(&scope(), &mut again);
        assert_eq!(again[0].state_since_unix_s, 1000);
        let mut changed = vec![snap(1, AgentStatus::Blocked)];
        since.stamp_agents(&scope(), &mut changed);
        assert_eq!(changed[0].state_since_unix_s, 1050);
    }

    #[test]
    fn a_read_that_started_before_an_observation_never_replaces_it() {
        let (now, since) = fake_clock();
        let mut first = vec![snap(1, AgentStatus::Working)];
        since.stamp_agents(&scope(), &mut first);
        // t0: a read starts and will report Working.
        let t0 = since.begin_read();
        // t1: the event lands.
        now.store(1100, Ordering::SeqCst);
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Blocked),
            1100
        );
        // t2: the stale read returns; the entry is untouched.
        now.store(1200, Ordering::SeqCst);
        let mut stale = vec![snap(1, AgentStatus::Working)];
        since.stamp_agents_read(&scope(), &mut stale, t0);
        assert_eq!(
            stale[0].state_since_unix_s, 0,
            "a superseded Working row must not carry Blocked's stamp"
        );
        // t3: a read started after the observation still sees Blocked.
        now.store(1300, Ordering::SeqCst);
        let t3 = since.begin_read();
        let mut owed = vec![snap(1, AgentStatus::Blocked)];
        since.stamp_agents_read(&scope(), &mut owed, t3);
        assert_eq!(owed[0].state_since_unix_s, 1100);
        // A read started after the observation restamps a genuinely new status.
        now.store(1400, Ordering::SeqCst);
        let t4 = since.begin_read();
        let mut idle = vec![snap(1, AgentStatus::Idle)];
        since.stamp_agents_read(&scope(), &mut idle, t4);
        assert_eq!(idle[0].state_since_unix_s, 1400);
    }

    #[test]
    fn a_stale_read_neither_forgets_nor_overwrites_a_newer_agent() {
        let (now, since) = fake_clock();
        let t0 = since.begin_read();
        now.store(1100, Ordering::SeqCst);
        since.observe(&scope(), 7, "claude", AgentStatus::Blocked);
        // The read predates pane 7 entirely: it must not forget it.
        since.stamp_agents_read(&scope(), &mut [], t0);
        now.store(1200, Ordering::SeqCst);
        assert_eq!(
            since.observe(&scope(), 7, "claude", AgentStatus::Blocked),
            1100
        );
    }

    #[test]
    fn removed_and_readded_agent_gets_a_new_stamp() {
        let (now, since) = fake_clock();
        let mut list = vec![snap(1, AgentStatus::Idle)];
        since.stamp_agents(&scope(), &mut list);
        now.store(2000, Ordering::SeqCst);
        since.stamp_agents(&scope(), &mut []);
        now.store(3000, Ordering::SeqCst);
        let mut back = vec![snap(1, AgentStatus::Idle)];
        since.stamp_agents(&scope(), &mut back);
        assert_eq!(back[0].state_since_unix_s, 3000);
        // A close event forgets too.
        now.store(4000, Ordering::SeqCst);
        since.forget(&scope(), 1);
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Idle),
            4000
        );
    }

    #[test]
    fn no_agents_stamps_nothing_and_scopes_are_independent() {
        let (now, since) = fake_clock();
        let mut none: Vec<AgentSnapshot> = Vec::new();
        since.stamp_agents(&scope(), &mut none);
        assert!(none.is_empty());
        let other = EventScope::new(crate::cli::BackendKind::Tmux, "other");
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Idle),
            1000
        );
        now.store(1100, Ordering::SeqCst);
        assert_eq!(since.observe(&other, 1, "claude", AgentStatus::Idle), 1100);
        // Sweeping `other` leaves `scope()` alone.
        since.stamp_agents(&other, &mut []);
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Idle),
            1000
        );
    }

    #[test]
    fn layout_marks_share_the_stamp_with_the_inventory() {
        use crate::multiplexer::types::{PaneSnapshot, TabSnapshot};
        let (now, since) = fake_clock();
        let mut list = vec![snap(4, AgentStatus::Blocked)];
        since.stamp_agents(&scope(), &mut list);
        now.store(1500, Ordering::SeqCst);
        let pane = PaneSnapshot {
            id: 4,
            agent: Some(AgentMark {
                kind: "claude".into(),
                name: None,
                status: AgentStatus::Blocked,
                state_since_unix_s: 0,
            }),
            ..Default::default()
        };
        let mut layout = LayoutSnapshot {
            tabs: vec![TabSnapshot {
                panes: vec![pane],
                ..Default::default()
            }],
        };
        since.stamp_layout(&scope(), &mut layout);
        let mark = layout.tabs[0].panes[0].agent.as_ref().unwrap();
        assert_eq!(mark.state_since_unix_s, list[0].state_since_unix_s);
    }

    #[test]
    fn a_layout_read_that_started_before_an_observation_keeps_it() {
        use crate::multiplexer::types::{PaneSnapshot, TabSnapshot};
        let (now, since) = fake_clock();
        let t0 = since.begin_read();
        now.store(1100, Ordering::SeqCst);
        since.observe(&scope(), 4, "claude", AgentStatus::Blocked);
        now.store(1200, Ordering::SeqCst);
        let pane = PaneSnapshot {
            id: 4,
            agent: Some(AgentMark {
                kind: "claude".into(),
                name: None,
                status: AgentStatus::Working,
                state_since_unix_s: 0,
            }),
            ..Default::default()
        };
        let mut layout = LayoutSnapshot {
            tabs: vec![TabSnapshot {
                panes: vec![pane],
                ..Default::default()
            }],
        };
        since.stamp_layout_read(&scope(), &mut layout, t0);
        let mark = layout.tabs[0].panes[0].agent.as_ref().unwrap();
        assert_eq!(
            mark.state_since_unix_s, 0,
            "a superseded Working mark must not carry Blocked's stamp"
        );
        // The entry survived untouched: observing the event status again
        // returns the original stamp.
        now.store(1300, Ordering::SeqCst);
        assert_eq!(
            since.observe(&scope(), 4, "claude", AgentStatus::Blocked),
            1100
        );
    }

    #[test]
    fn a_superseded_read_gets_unknown_and_the_map_keeps_the_newer_status() {
        let (now, since) = fake_clock();
        let mut first = vec![snap(1, AgentStatus::Working)];
        since.stamp_agents(&scope(), &mut first);
        assert_eq!(first[0].state_since_unix_s, 1000);
        // t0: a read starts; it will report Working.
        let t0 = since.begin_read();
        // t1: the bus event lands: Blocked since 1100.
        now.store(1100, Ordering::SeqCst);
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Blocked),
            1100
        );
        // t2: the stale read reporting Working is answered with the unknown
        // stamp, not Blocked's.
        now.store(1200, Ordering::SeqCst);
        let mut stale = vec![snap(1, AgentStatus::Working)];
        since.stamp_agents_read(&scope(), &mut stale, t0);
        assert_eq!(stale[0].status, AgentStatus::Working);
        assert_eq!(stale[0].state_since_unix_s, 0);
        // The map still holds Blocked since 1100.
        assert_eq!(
            since.observe(&scope(), 1, "claude", AgentStatus::Blocked),
            1100
        );
        // A stale read that reports the stored status keeps the stored stamp.
        let mut matching = vec![snap(1, AgentStatus::Blocked)];
        since.stamp_agents_read(&scope(), &mut matching, t0);
        assert_eq!(matching[0].state_since_unix_s, 1100);
    }

    #[test]
    fn a_superseded_layout_read_gets_unknown_and_a_matching_one_keeps_the_stamp() {
        use crate::multiplexer::types::{PaneSnapshot, TabSnapshot};
        let (now, since) = fake_clock();
        let mut first = vec![snap(4, AgentStatus::Working)];
        since.stamp_agents(&scope(), &mut first);
        let t0 = since.begin_read();
        now.store(1100, Ordering::SeqCst);
        since.observe(&scope(), 4, "claude", AgentStatus::Blocked);
        let layout_reporting = |status: AgentStatus| LayoutSnapshot {
            tabs: vec![TabSnapshot {
                panes: vec![PaneSnapshot {
                    id: 4,
                    agent: Some(AgentMark {
                        kind: "claude".into(),
                        name: None,
                        status,
                        state_since_unix_s: 0,
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut working = layout_reporting(AgentStatus::Working);
        since.stamp_layout_read(&scope(), &mut working, t0);
        let mark = working.tabs[0].panes[0].agent.as_ref().unwrap();
        assert_eq!(mark.state_since_unix_s, 0);
        let mut blocked = layout_reporting(AgentStatus::Blocked);
        since.stamp_layout_read(&scope(), &mut blocked, t0);
        let mark = blocked.tabs[0].panes[0].agent.as_ref().unwrap();
        assert_eq!(mark.state_since_unix_s, 1100);
    }

    #[test]
    fn set_pane_stamps_increasing_sequence() {
        let state = AgentState::new();
        let a = state.set_pane(1, row("s", AgentStatus::Working));
        let b = state.set_pane(2, row("s", AgentStatus::Working));
        let c = state.set_pane(1, row("s", AgentStatus::Blocked));
        assert!(a < b && b < c);
        let rows = state.rows_for_session("s");
        assert_eq!(rows[0].1.change_seq, c);
        assert_eq!(rows[1].1.change_seq, b);
    }

    #[test]
    fn completion_seq_follows_done_transitions() {
        let state = AgentState::new();
        state.set_pane(1, row("s", AgentStatus::Working));
        assert_eq!(state.rows_for_session("s")[0].1.completion_seq, None);
        let done = state.set_pane(1, row("s", AgentStatus::Done));
        assert_eq!(state.rows_for_session("s")[0].1.completion_seq, Some(done));
        let again = state.set_pane(1, row("s", AgentStatus::Done));
        assert!(again > done);
        assert_eq!(state.rows_for_session("s")[0].1.completion_seq, Some(done));
        state.set_pane(1, row("s", AgentStatus::Working));
        assert_eq!(state.rows_for_session("s")[0].1.completion_seq, None);
        let redone = state.set_pane(1, row("s", AgentStatus::Done));
        assert_eq!(
            state.rows_for_session("s")[0].1.completion_seq,
            Some(redone)
        );
    }

    #[test]
    fn touch_output_sets_and_survives_updates() {
        let state = AgentState::new();
        let at = Instant::now();
        state.touch_output(9, at);
        assert!(state.rows_for_session("s").is_empty());
        state.set_pane(9, row("s", AgentStatus::Working));
        assert_eq!(state.rows_for_session("s")[0].1.last_output, None);
        state.touch_output(9, at);
        assert_eq!(state.rows_for_session("s")[0].1.last_output, Some(at));
        state.set_pane(9, row("s", AgentStatus::Idle));
        assert_eq!(state.rows_for_session("s")[0].1.last_output, Some(at));
    }

    #[test]
    fn remove_pane_reports_presence() {
        let state = AgentState::new();
        state.set_pane(1, row("s", AgentStatus::Idle));
        assert!(state.remove_pane(1));
        assert!(!state.remove_pane(1));
        assert!(state.mark(1).is_none());
    }

    #[test]
    fn remove_session_returns_its_panes_only() {
        let state = AgentState::new();
        state.set_pane(3, row("a", AgentStatus::Idle));
        state.set_pane(1, row("a", AgentStatus::Idle));
        state.set_pane(2, row("b", AgentStatus::Idle));
        assert_eq!(state.remove_session("a"), vec![1, 3]);
        assert!(state.rows_for_session("a").is_empty());
        assert_eq!(state.rows_for_session("b").len(), 1);
        assert!(state.remove_session("a").is_empty());
    }

    #[test]
    fn rows_for_session_filters_and_sorts() {
        let state = AgentState::new();
        state.set_pane(5, row("a", AgentStatus::Idle));
        state.set_pane(2, row("a", AgentStatus::Idle));
        state.set_pane(4, row("b", AgentStatus::Idle));
        let panes: Vec<u32> = state
            .rows_for_session("a")
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        assert_eq!(panes, vec![2, 5]);
    }

    #[test]
    fn mark_maps_kind_name_and_status() {
        let state = AgentState::new();
        assert!(state.mark(1).is_none());
        state.set_pane(1, row("s", AgentStatus::Blocked));
        let mark = state.mark(1).unwrap();
        assert_eq!(mark.kind, "claude");
        assert_eq!(mark.name.as_deref(), Some("Claude"));
        assert_eq!(mark.status, AgentStatus::Blocked);
    }
}
