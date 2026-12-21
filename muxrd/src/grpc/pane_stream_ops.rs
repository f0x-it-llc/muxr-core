//! `WatchPanes`: read-only mirrors of the other panes of a tab (capability
//! `pane-streams`). See `proto/README.md#pane-streams` for the wire contract.
//!
//! The service side of the feature, kept free of backend detail: it
//! authenticates and resolves the session like every session RPC, refuses a
//! backend that has no pane streams (`UNIMPLEMENTED`), resolves
//! `exclude_connection_id` to a live attach of the same credential, applies
//! the read-only rule (a read-only credential watches only the tab its own
//! attach shows), clamps `max_panes`, and then hands the backend a neutral
//! [`PaneStreamRequest`] through [`MuxBackend::watch_panes`].
//!
//! What comes back is a [`PaneStream`] of neutral items. A pump task maps them
//! to `PaneStreamFrame`s and enforces the ordering contract whatever the
//! adapter does: revisions are stamped here, a render for a pane the last
//! layout does not mirror is dropped, and a pane's increments are dropped until
//! its first seed. The stream ends when the client goes, when a later stream
//! with the same `client_instance_id` under the same token replaces it, when the
//! excluded attach ends, when the adapter ends it, or — with `UNAUTHENTICATED` —
//! when the session token stops validating (re-checked every
//! [`TOKEN_RECHECK_INTERVAL`], as `WatchAgents` does). Dropping the
//! [`PaneStream`] when the pump ends is the backend's cancel signal.
//!
//! [`MuxBackend::watch_panes`]: crate::multiplexer::MuxBackend::watch_panes

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Interval, MissedTickBehavior};
use tonic::{Request, Response, Status};

use crate::cli::BackendKind;
use crate::multiplexer::{
    ExcludedAttach, LayoutSnapshot, MuxBackend, PaneRef, PaneStream, PaneStreamError,
    PaneStreamItem, PaneStreamLayout, PaneStreamRender, PaneStreamRequest, PaneStreamTab,
    UnknownSession, UnknownSpace, make_id, pane_stream_cap, resolve_session_kind,
};
use crate::proto::{
    PaneGone, PaneLayoutEvent, PaneMsg, PaneRender, PaneStreamFrame, WatchPanesReq,
    pane_stream_frame,
};
use crate::relay::{
    AttachKey, AttachLease, AttachRegistry, LiveAttach, LiveAttachRegistry, TOKEN_RECHECK_INTERVAL,
    next_attach_arrival,
};

use super::MuxrService;
use super::helpers::{agent_mark_msg, session_is_read_only, short_conn};
use super::layout::pane_is_client_visible;

/// Ceiling on the backend's blocking open (`watch_panes`), which may connect
/// one observer per mirrored pane before it returns. Matches the bound
/// `ListAgents` puts on its backend read.
const WATCH_PANES_OPEN_TIMEOUT: Duration = Duration::from_secs(18);

/// Ceiling on the read-only tab check's layout read.
const LAYOUT_CHECK_TIMEOUT: Duration = Duration::from_secs(18);

/// Bound on one stream's response channel. Frames wait here for the client;
/// when it is full the pump stops reading the backend, whose own channel then
/// fills, which is the adapter's cue to coalesce (`PANE_STREAM_BYTE_BUDGET`).
const FRAME_CHANNEL_BOUND: usize = 64;

/// The `WatchPanes` response stream type.
pub(super) type PaneStreamFrames =
    Pin<Box<dyn futures::Stream<Item = Result<PaneStreamFrame, Status>> + Send>>;

/// A blocking session-token check (`ipc::validate_session_token` in
/// production). Always called on the blocking pool.
type TokenValidator = Arc<dyn Fn(&str) -> anyhow::Result<bool> + Send + Sync>;

// ─── Process-wide state ───────────────────────────────────────────────────────

/// One `WatchPanes` stream per `(token, client_instance_id)`: a later stream
/// with the same key replaces the earlier one, exactly as `AttachTerminal`
/// eviction works (and with the same registry type), but in a registry of its
/// own so a pane stream and an attach of one view never evict each other.
static PANE_STREAM_INSTANCES: std::sync::LazyLock<AttachRegistry> =
    std::sync::LazyLock::new(AttachRegistry::new);

/// What one open needs besides the request: the registries it resolves and
/// registers against, and the token re-check. Production uses the process-wide
/// registries; tests build their own.
#[derive(Clone)]
struct StreamEnv {
    attaches: LiveAttachRegistry,
    instances: AttachRegistry,
    validate: TokenValidator,
    token_recheck: Duration,
}

impl StreamEnv {
    fn production() -> Self {
        Self {
            attaches: crate::relay::live_attaches().clone(),
            instances: PANE_STREAM_INSTANCES.clone(),
            validate: Arc::new(|t: &str| crate::ipc::validate_session_token(t)),
            token_recheck: TOKEN_RECHECK_INTERVAL,
        }
    }
}

// ─── Open ─────────────────────────────────────────────────────────────────────

impl MuxrService {
    /// Open a `WatchPanes` stream (see the module doc). A read, permitted for
    /// read-only tokens under the read-only tab rule.
    pub(super) async fn watch_panes_impl(
        &self,
        request: Request<WatchPanesReq>,
    ) -> Result<Response<PaneStreamFrames>, Status> {
        let stream = self
            .open_pane_stream(request, &StreamEnv::production())
            .await?;
        Ok(Response::new(Box::pin(stream)))
    }

    async fn open_pane_stream(
        &self,
        request: Request<WatchPanesReq>,
        env: &StreamEnv,
    ) -> Result<FrameStream, Status> {
        // Stamped before anything slow: of two streams with one instance id,
        // the later-received one wins (`AttachRegistry::register`).
        let arrival = next_attach_arrival();
        let token = request
            .extensions()
            .get::<crate::auth::SessionToken>()
            .map(|t| t.0.clone());
        // Fail closed: an absent extension counts as read-only.
        let read_only = session_is_read_only(&request);
        let req = request.into_inner();
        let (kind, backend, bare) = resolve_session_kind(&self.backends, &req.session)?;
        // FS3: connection ids are capabilities — 8 characters at most in logs.
        log::info!(
            "WatchPanes: session='{}' tab={} max_panes={} exclude={}… read_only={read_only}",
            req.session,
            req.tab_id,
            req.max_panes,
            short_conn(&req.exclude_connection_id)
        );

        if !backend.supports_pane_streams() {
            log::info!("WatchPanes: the {kind} backend does not serve pane streams");
            return Err(unsupported_status(kind));
        }

        let excluded = if req.exclude_connection_id.is_empty() {
            None
        } else {
            Some(resolve_excluded_attach(
                &env.attaches,
                &req.exclude_connection_id,
                &make_id(kind, &bare),
                token.as_deref(),
            )?)
        };

        let tab = if read_only {
            let Some(attach) = excluded.as_ref() else {
                log::info!("WatchPanes: read-only caller named no attach → permission_denied");
                return Err(Status::permission_denied(
                    "a read-only token may watch only the tab its attach shows: \
                     name that attach in exclude_connection_id",
                ));
            };
            if req.tab_id != 0 {
                let attach_pane = *attach.pane.borrow();
                self.check_read_only_tab(
                    &backend,
                    &bare,
                    &req.exclude_connection_id,
                    attach_pane,
                    req.tab_id,
                )
                .await?;
            }
            // Whatever tab was named, a viewer's stream follows its attach and
            // so never shows a tab the attach does not.
            PaneStreamTab::FollowAttach
        } else if req.tab_id != 0 {
            PaneStreamTab::Fixed(req.tab_id)
        } else if excluded.is_some() {
            PaneStreamTab::FollowAttach
        } else {
            PaneStreamTab::Active
        };

        let max_panes = pane_stream_cap(req.max_panes);
        let excluded_pane = excluded.as_ref().map(|a| a.pane.clone());
        let backend_req = PaneStreamRequest {
            session: bare.clone(),
            tab,
            max_panes,
            exclude: excluded.map(|a| ExcludedAttach { pane: a.pane }),
            read_only,
        };
        log::debug!("WatchPanes: session='{bare}' opening {tab:?}, up to {max_panes} pane(s)");
        let stream = open_backend_stream(kind, backend, backend_req).await?;

        // Registration is the last setup step, as in `attach_relay`: a failed
        // or cancelled open never replaces the live stream.
        let stream_id = format!("{:032x}", rand::random::<u128>());
        let key = AttachKey::new(token.as_deref(), &req.client_instance_id);
        let (lease, replaced) = env.instances.register(key, &stream_id, arrival);
        if let (Some(key), Some(replaced)) = (lease.key(), replaced) {
            log::info!(
                "WatchPanes: instance {} reopened as stream {}… — replacing stream {}…",
                key.redacted_instance_id(),
                &stream_id[..8],
                short_conn(&replaced)
            );
        }

        let (tx, rx) = mpsc::channel(FRAME_CHANNEL_BOUND);
        let (fatal_tx, fatal_rx) = oneshot::channel();
        let pump = Pump {
            label: format!("{}…", &stream_id[..8]),
            kind,
            stream,
            excluded: excluded_pane,
            lease,
            token,
            validate: Arc::clone(&env.validate),
            token_recheck: env.token_recheck,
            mapper: FrameMapper::default(),
        };
        tokio::spawn(pump.run(tx, fatal_tx));
        Ok(FrameStream {
            rx,
            fatal: Some(fatal_rx),
            done: false,
        })
    }

    /// Refuse a read-only caller a `tab_id` other than the tab its attach
    /// shows. Fails closed: the attach's pane must be known and listed in the
    /// named tab of the attach's own space.
    async fn check_read_only_tab(
        &self,
        backend: &Arc<dyn MuxBackend>,
        bare: &str,
        connection_id: &str,
        attach_pane: Option<PaneRef>,
        tab_id: u64,
    ) -> Result<(), Status> {
        let space = if backend.supports_spaces() {
            self.view_state
                .get(connection_id)
                .and_then(|entry| entry.state.current_space.clone())
        } else {
            None
        };
        let backend = Arc::clone(backend);
        let session = bare.to_owned();
        let read = tokio::time::timeout(
            LAYOUT_CHECK_TIMEOUT,
            tokio::task::spawn_blocking(move || {
                backend.query_layout_for_space(&session, space.as_deref())
            }),
        )
        .await;
        let layout = match read {
            Ok(Ok(Ok(layout))) => layout,
            Ok(Ok(Err(e))) => {
                if UnknownSession::in_chain(&e) || e.downcast_ref::<UnknownSpace>().is_some() {
                    log::info!("WatchPanes: tab check for '{bare}' found no session → not_found");
                    return Err(Status::not_found("session: no such session"));
                }
                log::warn!("WatchPanes: tab check layout read failed for '{bare}': {e:#}");
                return Err(Status::internal("WatchPanes: backend layout read failed"));
            }
            Ok(Err(e)) => {
                log::warn!("WatchPanes: tab check task failed: {e}");
                return Err(Status::internal("WatchPanes: layout read task failed"));
            }
            Err(_elapsed) => {
                log::warn!("WatchPanes: tab check layout read for '{bare}' timed out");
                return Err(Status::internal(
                    "WatchPanes: backend layout read timed out",
                ));
            }
        };
        match read_only_tab_refusal(&layout, attach_pane, tab_id) {
            None => Ok(()),
            Some(refusal) => {
                log::info!("WatchPanes: read-only tab refused: {refusal}");
                Err(Status::permission_denied(refusal))
            }
        }
    }
}

/// The `UNIMPLEMENTED` answer for a session whose backend has no pane streams.
fn unsupported_status(kind: BackendKind) -> Status {
    Status::unimplemented(format!(
        "WatchPanes: the {kind} backend does not serve pane streams"
    ))
}

/// Map a backend's pane-stream error to a client status. The cause of an
/// internal failure goes to the log only.
fn pane_stream_status(kind: BackendKind, err: PaneStreamError) -> Status {
    match err {
        PaneStreamError::Unsupported(why) => {
            log::info!("WatchPanes: the {kind} backend refused as unsupported: {why}");
            unsupported_status(kind)
        }
        PaneStreamError::Unavailable(why) => {
            log::info!("WatchPanes: the {kind} backend cannot serve pane streams: {why}");
            Status::failed_precondition(format!("WatchPanes: {why}"))
        }
        PaneStreamError::Failed(e) if UnknownSession::in_chain(&e) => {
            log::info!("WatchPanes: {kind} names no such session: {e:#}");
            Status::not_found("session: no such session")
        }
        PaneStreamError::Failed(e) => {
            log::warn!("WatchPanes: the {kind} backend failed: {e:#}");
            Status::internal("WatchPanes: backend failed")
        }
    }
}

/// Call the backend's blocking open on the blocking pool, bounded by
/// [`WATCH_PANES_OPEN_TIMEOUT`]. A stream that opens after the timeout is
/// dropped where it lands, which cancels it.
async fn open_backend_stream(
    kind: BackendKind,
    backend: Arc<dyn MuxBackend>,
    req: PaneStreamRequest,
) -> Result<PaneStream, Status> {
    let open = tokio::task::spawn_blocking(move || backend.watch_panes(req));
    match tokio::time::timeout(WATCH_PANES_OPEN_TIMEOUT, open).await {
        Ok(Ok(Ok(stream))) => Ok(stream),
        Ok(Ok(Err(e))) => Err(pane_stream_status(kind, e)),
        Ok(Err(e)) => {
            log::warn!("WatchPanes: open task failed: {e}");
            Err(Status::internal("WatchPanes: open task failed"))
        }
        Err(_elapsed) => {
            log::warn!(
                "WatchPanes: the {kind} backend did not open within {WATCH_PANES_OPEN_TIMEOUT:?}"
            );
            Err(Status::internal("WatchPanes: backend open timed out"))
        }
    }
}

/// Resolve `exclude_connection_id` to a live attach that the caller's own
/// token opened on this session. An unknown id, an attach of another token
/// and an attach of another session get one answer, so the refusal tells a
/// caller nothing about attaches that are not its own.
fn resolve_excluded_attach(
    attaches: &LiveAttachRegistry,
    connection_id: &str,
    session: &str,
    token: Option<&str>,
) -> Result<LiveAttach, Status> {
    let caller = token.map(crate::auth::TokenIdentity::of);
    match attaches.lookup(connection_id) {
        Some(attach) if attach.session == session && caller.is_some() && attach.token == caller => {
            Ok(attach)
        }
        found => {
            log::info!(
                "WatchPanes: exclude_connection_id={}… refused ({})",
                short_conn(connection_id),
                match found {
                    None => "no live attach",
                    Some(a) if a.session != session => "attach of another session",
                    Some(_) => "attach of another token",
                }
            );
            Err(Status::failed_precondition(
                "WatchPanes: exclude_connection_id names no live attach of this token on \
                 this session (reattach required)",
            ))
        }
    }
}

/// Why a read-only caller may not watch `tab_id`, or `None` when its attach
/// shows that tab: the attach's pane must be known and listed in it.
fn read_only_tab_refusal(
    layout: &LayoutSnapshot,
    attach_pane: Option<PaneRef>,
    tab_id: u64,
) -> Option<String> {
    let Some(pane) = attach_pane else {
        return Some(format!(
            "tab {tab_id}: the attach's pane is not known yet; a read-only token may watch \
             only the tab its attach shows (send tab_id 0)"
        ));
    };
    let shown = layout.tabs.iter().find(|t| {
        t.panes
            .iter()
            .any(|p| p.id == pane.id && p.is_plugin == pane.is_plugin)
    });
    match shown {
        Some(tab) if tab.tab_id == tab_id => None,
        _ => Some(format!(
            "tab {tab_id} is not the tab the attach shows; a read-only token may watch only \
             that tab"
        )),
    }
}

// ─── Frame mapping ────────────────────────────────────────────────────────────

/// Maps neutral items to frames and holds the ordering contract.
#[derive(Debug, Default)]
struct FrameMapper {
    /// Revision of the last layout sent; 0 before the first.
    revision: u64,
    /// Panes the last layout lists and does not mark unmirrored.
    mirrorable: HashSet<u32>,
    /// Mirrorable panes that have had a seed since they became mirrorable.
    seeded: HashSet<u32>,
}

/// What one item becomes.
#[derive(Debug)]
enum Mapped {
    Frame(PaneStreamFrame),
    /// Dropped by the ordering contract (reason, for the debug log).
    Dropped(&'static str),
    /// The adapter failed; the stream ends with this error.
    Failed(PaneStreamError),
}

impl FrameMapper {
    /// Map one item. `excluded` is the excluded attach's pane right now.
    fn map(&mut self, item: PaneStreamItem, excluded: Option<PaneRef>) -> Mapped {
        match item {
            PaneStreamItem::Layout(layout) => Mapped::Frame(self.layout(layout)),
            PaneStreamItem::Render(render) => self.render(render, excluded),
            PaneStreamItem::Gone { pane_id } => {
                self.seeded.remove(&pane_id);
                Mapped::Frame(frame(pane_stream_frame::Kind::Gone(PaneGone { pane_id })))
            }
            PaneStreamItem::Failed(e) => Mapped::Failed(e),
        }
    }

    fn layout(&mut self, layout: PaneStreamLayout) -> PaneStreamFrame {
        self.revision += 1;
        let unmirrored: HashSet<u32> = layout.unmirrored_pane_ids.iter().copied().collect();
        let panes: Vec<PaneMsg> = layout
            .panes
            .iter()
            .filter(|p| pane_is_client_visible(p.is_plugin))
            .map(pane_msg)
            .collect();
        self.mirrorable = panes
            .iter()
            .map(|p| p.id)
            .filter(|id| !unmirrored.contains(id))
            .collect();
        self.seeded.retain(|id| self.mirrorable.contains(id));
        let area = layout
            .area
            .unwrap_or(crate::multiplexer::PaneGrid { cols: 0, rows: 0 });
        frame(pane_stream_frame::Kind::Layout(PaneLayoutEvent {
            tab_id: layout.tab_id,
            area_cols: area.cols,
            area_rows: area.rows,
            panes,
            focused_pane_id: layout.focused_pane_id.unwrap_or(0),
            revision: self.revision,
            unmirrored_pane_ids: layout.unmirrored_pane_ids,
        }))
    }

    fn render(&mut self, render: PaneStreamRender, excluded: Option<PaneRef>) -> Mapped {
        let pane_id = render.pane_id;
        if !self.mirrorable.contains(&pane_id) {
            return Mapped::Dropped("pane not mirrored by the last layout");
        }
        if excluded.is_some_and(|p| !p.is_plugin && p.id == pane_id) {
            return Mapped::Dropped("pane is the excluded attach's");
        }
        let (reset, cols, rows) = match render.seed {
            Some(grid) => {
                self.seeded.insert(pane_id);
                (true, grid.cols, grid.rows)
            }
            None if self.seeded.contains(&pane_id) => (false, 0, 0),
            None => return Mapped::Dropped("increment before the pane's first seed"),
        };
        Mapped::Frame(frame(pane_stream_frame::Kind::Render(PaneRender {
            pane_id,
            data: render.data,
            reset,
            revision: self.revision,
            cols,
            rows,
        })))
    }
}

fn frame(kind: pane_stream_frame::Kind) -> PaneStreamFrame {
    PaneStreamFrame { kind: Some(kind) }
}

/// A neutral pane as `PaneMsg`, with the backend's own focus.
fn pane_msg(p: &crate::multiplexer::PaneSnapshot) -> PaneMsg {
    PaneMsg {
        id: p.id,
        title: p.title.clone(),
        is_focused: p.is_focused,
        is_floating: p.is_floating,
        exited: p.exited,
        command: p.command.clone(),
        cwd: p.cwd.clone(),
        x: p.x,
        y: p.y,
        rows: p.rows,
        cols: p.cols,
        is_plugin: p.is_plugin,
        is_fullscreen: p.is_fullscreen,
        agent: p.agent.as_ref().map(agent_mark_msg),
    }
}

// ─── Pump ─────────────────────────────────────────────────────────────────────

/// One open stream's pump task.
struct Pump {
    /// The stream id's first 8 characters, for logs.
    label: String,
    kind: BackendKind,
    /// Dropped when the pump ends: the backend's cancel signal.
    stream: PaneStream,
    /// The excluded attach's pane; its sender drops when the attach ends.
    excluded: Option<watch::Receiver<Option<PaneRef>>>,
    lease: AttachLease,
    token: Option<String>,
    validate: TokenValidator,
    token_recheck: Duration,
    mapper: FrameMapper,
}

/// Why the pump stopped.
#[derive(Debug)]
enum End {
    /// The client went away.
    Gone,
    /// A later stream with the same instance id took over.
    Replaced,
    /// The excluded attach ended.
    AttachEnded,
    /// The adapter ended the stream without an error.
    BackendEnded,
    /// The session token no longer validates.
    Revoked,
    /// The adapter failed; the stream ends with this status.
    Failed(Status),
}

impl Pump {
    async fn run(mut self, tx: mpsc::Sender<PaneStreamFrame>, fatal: oneshot::Sender<Status>) {
        let mut recheck = tokio::time::interval(self.token_recheck);
        // The first tick fires immediately; the auth layer validated at open.
        recheck.set_missed_tick_behavior(MissedTickBehavior::Delay);
        recheck.tick().await;

        let end = loop {
            tokio::select! {
                () = tx.closed() => break End::Gone,
                () = self.lease.evicted() => break End::Replaced,
                _ = recheck.tick() => {
                    if !self.token_still_valid().await {
                        break End::Revoked;
                    }
                }
                changed = attach_changed(self.excluded.as_mut()) => {
                    if changed.is_err() {
                        break End::AttachEnded;
                    }
                }
                item = self.stream.recv() => {
                    let Some(item) = item else { break End::BackendEnded };
                    let excluded = self.excluded.as_ref().and_then(|rx| *rx.borrow());
                    match self.mapper.map(item, excluded) {
                        Mapped::Frame(f) => {
                            if let Err(end) = self.deliver(&tx, &mut recheck, f).await {
                                break end;
                            }
                        }
                        Mapped::Dropped(why) => {
                            log::debug!("WatchPanes [{}]: dropped a render: {why}", self.label);
                        }
                        Mapped::Failed(e) => break End::Failed(pane_stream_status(self.kind, e)),
                    }
                }
            }
        };
        match end {
            End::Revoked => {
                log::warn!(
                    "WatchPanes [{}]: token no longer valid — ending stream",
                    self.label
                );
                let _ = fatal.send(Status::unauthenticated("session token no longer valid"));
            }
            End::Failed(status) => {
                log::info!(
                    "WatchPanes [{}]: ended by the backend: {}",
                    self.label,
                    status.message()
                );
                let _ = fatal.send(status);
            }
            other => log::info!("WatchPanes [{}]: ended ({other:?})", self.label),
        }
        // `self.stream` drops with `self`: the backend closes its observers.
    }

    /// Hand one frame to the client, waiting for room while still honouring
    /// the client's departure, replacement and the token re-check, so a client
    /// that stops reading cannot hold the stream or delay a revocation.
    async fn deliver(
        &mut self,
        tx: &mpsc::Sender<PaneStreamFrame>,
        recheck: &mut Interval,
        f: PaneStreamFrame,
    ) -> Result<(), End> {
        loop {
            tokio::select! {
                () = tx.closed() => return Err(End::Gone),
                () = self.lease.evicted() => return Err(End::Replaced),
                _ = recheck.tick() => {
                    if !self.token_still_valid().await {
                        return Err(End::Revoked);
                    }
                }
                permit = tx.reserve() => {
                    return match permit {
                        Ok(permit) => {
                            permit.send(f);
                            Ok(())
                        }
                        Err(_) => Err(End::Gone),
                    };
                }
            }
        }
    }

    /// Re-validate the session token on the blocking pool; absence, invalidity
    /// or any error fails closed (as `WatchAgents` and the attach relay do).
    async fn token_still_valid(&self) -> bool {
        let Some(token) = self.token.clone() else {
            log::warn!(
                "WatchPanes [{}]: no token to re-validate → failing closed",
                self.label
            );
            return false;
        };
        let validate = Arc::clone(&self.validate);
        match tokio::task::spawn_blocking(move || validate(&token)).await {
            Ok(Ok(valid)) => valid,
            Ok(Err(e)) => {
                log::warn!(
                    "WatchPanes [{}]: token re-validation error (failing closed): {e}",
                    self.label
                );
                false
            }
            Err(e) => {
                log::warn!(
                    "WatchPanes [{}]: token re-validation task failed (failing closed): {e}",
                    self.label
                );
                false
            }
        }
    }
}

/// Resolves when the excluded attach's pane changes (`Ok`) or the attach ends
/// (`Err`); pending forever when no attach is excluded.
async fn attach_changed(
    rx: Option<&mut watch::Receiver<Option<PaneRef>>>,
) -> Result<(), watch::error::RecvError> {
    match rx {
        Some(rx) => rx.changed().await,
        None => std::future::pending().await,
    }
}

// ─── Response stream ──────────────────────────────────────────────────────────

/// The `WatchPanes` response stream: the pump's bounded channel plus a one-shot
/// fatal status that overtakes it, so a revoked token or a backend failure ends
/// the stream even when frames a stalled client never read are still queued.
struct FrameStream {
    rx: mpsc::Receiver<PaneStreamFrame>,
    /// `None` once resolved, or once its sender went away without a status.
    fatal: Option<oneshot::Receiver<Status>>,
    /// The fatal status was delivered: the stream is over.
    done: bool,
}

impl futures::Stream for FrameStream {
    type Item = Result<PaneStreamFrame, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(fatal) = this.fatal.as_mut() {
            match Pin::new(fatal).poll(cx) {
                Poll::Ready(Ok(status)) => {
                    this.done = true;
                    this.fatal = None;
                    return Poll::Ready(Some(Err(status)));
                }
                Poll::Ready(Err(_)) => this.fatal = None,
                Poll::Pending => {}
            }
        }
        this.rx.poll_recv(cx).map(|f| f.map(Ok))
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
pub(in crate::grpc) mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::StreamExt;
    use tonic::Code;

    use super::*;
    use crate::auth::{SessionReadOnly, SessionToken};
    use crate::multiplexer::{
        ActionAck, BackendSet, DualHandle, PaneGrid, PaneSnapshot, ResizeDir, ResizeKind,
        ScrollDir, TabSnapshot, pane_stream_channel,
    };

    // ── Fake backend ─────────────────────────────────────────────────────────

    /// What the fake saw of one `watch_panes` call.
    #[derive(Debug)]
    pub(in crate::grpc) struct SeenRequest {
        pub(in crate::grpc) session: String,
        pub(in crate::grpc) tab: PaneStreamTab,
        pub(in crate::grpc) max_panes: usize,
        pub(in crate::grpc) read_only: bool,
        pub(in crate::grpc) exclude: Option<ExcludedAttach>,
    }

    /// A backend that serves pane streams: every open answers a layout of
    /// panes 1, 2 and 3 (2 unmirrored), a seed and an increment for pane 1 and
    /// a gone for pane 3, then keeps the stream open until the test drops its
    /// sender. Its layout holds tab 1 (panes 1-3) and tab 2 (pane 4).
    #[derive(Debug, Default)]
    pub(in crate::grpc) struct StreamBackend {
        pub(in crate::grpc) seen: Mutex<Vec<SeenRequest>>,
        pub(in crate::grpc) senders: Mutex<Vec<mpsc::Sender<PaneStreamItem>>>,
        /// Answer every open with `Unavailable`.
        pub(in crate::grpc) unavailable: bool,
        /// Script nothing: the test sends every item itself.
        pub(in crate::grpc) silent: bool,
    }

    pub(in crate::grpc) fn script() -> Vec<PaneStreamItem> {
        let pane = |id: u32| PaneSnapshot {
            id,
            cols: 40,
            rows: 10,
            ..PaneSnapshot::default()
        };
        vec![
            PaneStreamItem::Layout(PaneStreamLayout {
                tab_id: 1,
                area: Some(PaneGrid { cols: 80, rows: 24 }),
                panes: vec![pane(1), pane(2), pane(3)],
                focused_pane_id: Some(1),
                unmirrored_pane_ids: vec![2],
            }),
            PaneStreamItem::Render(PaneStreamRender {
                pane_id: 1,
                data: b"seed".to_vec(),
                seed: Some(PaneGrid { cols: 40, rows: 10 }),
            }),
            PaneStreamItem::Render(PaneStreamRender {
                pane_id: 1,
                data: b"more".to_vec(),
                seed: None,
            }),
            PaneStreamItem::Gone { pane_id: 3 },
        ]
    }

    impl StreamBackend {
        fn sender(&self, i: usize) -> mpsc::Sender<PaneStreamItem> {
            self.senders.lock().unwrap()[i].clone()
        }
    }

    impl MuxBackend for StreamBackend {
        fn supports_pane_streams(&self) -> bool {
            true
        }
        fn watch_panes(&self, req: PaneStreamRequest) -> Result<PaneStream, PaneStreamError> {
            self.seen.lock().unwrap().push(SeenRequest {
                session: req.session.clone(),
                tab: req.tab,
                max_panes: req.max_panes,
                read_only: req.read_only,
                exclude: req.exclude.clone(),
            });
            if self.unavailable {
                return Err(PaneStreamError::Unavailable(
                    "herdr without pane.layout".to_owned(),
                ));
            }
            let (tx, stream) = pane_stream_channel();
            if !self.silent {
                for item in script() {
                    tx.try_send(item).expect("a fresh channel has room");
                }
            }
            self.senders.lock().unwrap().push(tx);
            Ok(stream)
        }
        fn query_layout(&self, _: &str) -> anyhow::Result<LayoutSnapshot> {
            let tab = |tab_id: u64, ids: &[u32]| TabSnapshot {
                tab_id,
                panes: ids
                    .iter()
                    .map(|&id| PaneSnapshot {
                        id,
                        ..PaneSnapshot::default()
                    })
                    .collect(),
                ..TabSnapshot::default()
            };
            Ok(LayoutSnapshot {
                tabs: vec![tab(1, &[1, 2, 3]), tab(2, &[4])],
            })
        }

        // ── Everything else is out of these tests' scope ─────────────────────
        fn list_sessions(&self) -> anyhow::Result<Vec<(String, Duration)>> {
            unimplemented!()
        }
        fn list_sessions_with_resurrectables(&self) -> anyhow::Result<Vec<(String, u64, bool)>> {
            unimplemented!()
        }
        fn validate_session_name(&self, _: &str) -> Result<(), String> {
            unimplemented!()
        }
        fn create_session(&self, _: &str, _: Option<String>) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn kill_session(&self, _: &str) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn rename_session(&self, _: &str, _: String) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn write_to_pane(&self, _: &str, _: PaneRef, _: Vec<u8>) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn focus_pane(&self, _: &str, _: PaneRef) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn close_pane(&self, _: &str, _: PaneRef) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn new_pane(
            &self,
            _: &str,
            _: bool,
            _: Option<String>,
            _: Option<crate::multiplexer::SplitDirection>,
        ) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn rename_pane(&self, _: &str, _: PaneRef, _: String) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn resize_pane(
            &self,
            _: &str,
            _: PaneRef,
            _: ResizeKind,
            _: Option<ResizeDir>,
        ) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn toggle_pane_floating(&self, _: &str, _: PaneRef) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn toggle_pane_fullscreen(&self, _: &str, _: PaneRef) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn scroll_pane(&self, _: &str, _: PaneRef, _: ScrollDir) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn new_tab(&self, _: &str, _: Option<String>) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn close_tab(&self, _: &str, _: u64) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn go_to_tab(&self, _: &str, _: u64) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn rename_tab(&self, _: &str, _: u64, _: String) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn query_session_size(&self, _: &str) -> anyhow::Result<(u16, u16)> {
            unimplemented!()
        }
        fn pane_is_floating_with_visibility(
            &self,
            _: &str,
            _: PaneRef,
        ) -> anyhow::Result<(bool, bool, Option<PaneRef>)> {
            unimplemented!()
        }
        fn open_attach(&self, _: &str, _: u16, _: u16, _: bool) -> anyhow::Result<DualHandle> {
            unimplemented!()
        }
        fn backend_version(&self) -> String {
            "stream-stub".to_owned()
        }
    }

    // ── Harness ──────────────────────────────────────────────────────────────

    const SESSION: &str = "rex:work";
    const TOKEN_A: &str = "session-token-a";
    const TOKEN_B: &str = "session-token-b";

    struct Rig {
        backend: Arc<StreamBackend>,
        service: MuxrService,
        env: StreamEnv,
        /// Live attach guards, kept so the attaches stay registered.
        attaches: Vec<crate::relay::LiveAttachGuard>,
        valid: Arc<AtomicBool>,
    }

    fn rig_with(backend: StreamBackend, kind: BackendKind) -> Rig {
        let backend = Arc::new(backend);
        let service = MuxrService::with_backends(BackendSet::single(
            kind,
            Arc::clone(&backend) as Arc<dyn MuxBackend>,
        ));
        let valid = Arc::new(AtomicBool::new(true));
        let still = Arc::clone(&valid);
        let env = StreamEnv {
            attaches: LiveAttachRegistry::new(),
            instances: AttachRegistry::new(),
            validate: Arc::new(move |_: &str| Ok(still.load(Ordering::SeqCst))),
            token_recheck: Duration::from_secs(3600),
        };
        Rig {
            backend,
            service,
            env,
            attaches: Vec::new(),
            valid,
        }
    }

    fn rig() -> Rig {
        rig_with(StreamBackend::default(), BackendKind::Rex)
    }

    impl Rig {
        /// Register a live attach `conn` on `session` under `token`, showing `pane`.
        fn attach(&mut self, conn: &str, session: &str, token: &str, pane: Option<u32>) {
            let guard =
                self.env
                    .attaches
                    .register(conn, session, Some(token), pane.map(PaneRef::terminal));
            self.attaches.push(guard);
        }

        async fn open(&self, req: Request<WatchPanesReq>) -> Result<FrameStream, Status> {
            self.service.open_pane_stream(req, &self.env).await
        }

        fn seen(&self) -> std::sync::MutexGuard<'_, Vec<SeenRequest>> {
            self.backend.seen.lock().unwrap()
        }
    }

    fn req(
        session: &str,
        tab_id: u64,
        exclude: &str,
        max_panes: u32,
        instance: &str,
        token: Option<&str>,
        read_only: bool,
    ) -> Request<WatchPanesReq> {
        let mut req = Request::new(WatchPanesReq {
            session: session.to_owned(),
            tab_id,
            exclude_connection_id: exclude.to_owned(),
            max_panes,
            client_instance_id: instance.to_owned(),
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        if let Some(token) = token {
            req.extensions_mut().insert(SessionToken(token.to_owned()));
        }
        req
    }

    /// A read-write request with token A and nothing else set.
    fn rw(session: &str) -> Request<WatchPanesReq> {
        req(session, 0, "", 0, "", Some(TOKEN_A), false)
    }

    async fn next(stream: &mut FrameStream) -> Option<Result<PaneStreamFrame, Status>> {
        tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("the stream answers within 5 s")
    }

    async fn next_frame(stream: &mut FrameStream) -> pane_stream_frame::Kind {
        next(stream)
            .await
            .expect("the stream is open")
            .expect("no error")
            .kind
            .expect("a frame has a kind")
    }

    async fn assert_ended(stream: &mut FrameStream) {
        assert!(next(stream).await.is_none(), "the stream must end");
    }

    // ── Unsupported backends and session checks ──────────────────────────────

    /// Every backend that keeps the trait defaults (zellij, tmux, and herdr and
    /// rex until their adapters land) answers UNIMPLEMENTED naming the backend.
    #[tokio::test]
    async fn watch_panes_on_a_backend_without_pane_streams_is_unimplemented() {
        use crate::grpc::helpers::create_test_support::RecordingCreates;
        for (kind, session) in [
            (BackendKind::Herdr, "herdr:herdr"),
            (BackendKind::Rex, "rex:work"),
            (BackendKind::Tmux, "tmux:work"),
            (BackendKind::Zellij, "zellij:work"),
        ] {
            let backend: Arc<dyn MuxBackend> = if kind == BackendKind::Zellij {
                Arc::new(crate::multiplexer::ZellijBackend)
            } else {
                Arc::new(RecordingCreates::default())
            };
            let service = MuxrService::with_backends(BackendSet::single(kind, backend));
            let Err(err) = service.watch_panes_impl(rw(session)).await else {
                panic!("{kind}: a backend without pane streams must not open one");
            };
            assert_eq!(err.code(), Code::Unimplemented, "{kind}: {err:?}");
            assert!(err.message().contains(&kind.to_string()), "{kind}: {err:?}");
        }
    }

    /// The trait default itself refuses as unsupported, so a backend that
    /// claims support but forgets the entry still maps to UNIMPLEMENTED.
    #[test]
    fn the_trait_default_refuses_as_unsupported() {
        let backend = crate::multiplexer::ZellijBackend;
        assert!(!backend.supports_pane_streams());
        let refused = backend.watch_panes(PaneStreamRequest {
            session: "work".to_owned(),
            tab: PaneStreamTab::Active,
            max_panes: 8,
            exclude: None,
            read_only: false,
        });
        let Err(err) = refused else {
            panic!("the default must refuse");
        };
        assert!(matches!(err, PaneStreamError::Unsupported(_)), "{err}");
        assert_eq!(
            pane_stream_status(BackendKind::Tmux, err).code(),
            Code::Unimplemented
        );
    }

    /// The session goes through the same checks as every session RPC.
    #[tokio::test]
    async fn watch_panes_applies_the_session_checks() {
        let rig = rig();
        for (session, code) in [
            ("nope:work", Code::InvalidArgument),
            ("zellij:work", Code::NotFound),
            ("rex:../etc", Code::InvalidArgument),
        ] {
            let Err(err) = rig.open(rw(session)).await else {
                panic!("{session} must be refused");
            };
            assert_eq!(err.code(), code, "{session}: {err:?}");
        }
        assert!(
            rig.seen().is_empty(),
            "no refused request reached the backend"
        );
    }

    /// The backend's own refusals map to their statuses before the stream opens.
    #[tokio::test]
    async fn watch_panes_maps_an_unavailable_backend_to_failed_precondition() {
        let rig = rig_with(
            StreamBackend {
                unavailable: true,
                ..StreamBackend::default()
            },
            BackendKind::Herdr,
        );
        let Err(err) = rig.open(rw("herdr:herdr")).await else {
            panic!("an unavailable backend must not open a stream");
        };
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert!(err.message().contains("pane.layout"), "{err:?}");
    }

    #[test]
    fn a_failed_open_maps_unknown_sessions_to_not_found_and_the_rest_to_internal() {
        let unknown = PaneStreamError::Failed(
            anyhow::Error::new(UnknownSession::new("gone")).context("rex: detail"),
        );
        assert_eq!(
            pane_stream_status(BackendKind::Rex, unknown).code(),
            Code::NotFound
        );
        let failed = PaneStreamError::Failed(anyhow::anyhow!("socket /run/x.sock refused"));
        let status = pane_stream_status(BackendKind::Rex, failed);
        assert_eq!(status.code(), Code::Internal);
        assert!(!status.message().contains("/run"), "{status:?}");
    }

    // ── Streaming and ordering ───────────────────────────────────────────────

    /// A read-write caller with no attach watches the active tab: the layout
    /// comes first with revision 1, then the seed (reset, size), the
    /// increment, and the gone.
    #[tokio::test]
    async fn watch_panes_streams_layout_render_and_gone_in_order() {
        let rig = rig();
        let mut stream = rig.open(rw(SESSION)).await.expect("opens");
        {
            let seen = rig.seen();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].session, "work");
            assert_eq!(seen[0].tab, PaneStreamTab::Active);
            assert_eq!(seen[0].max_panes, 8);
            assert!(!seen[0].read_only);
            assert!(seen[0].exclude.is_none());
        }

        let pane_stream_frame::Kind::Layout(layout) = next_frame(&mut stream).await else {
            panic!("the first frame is the layout");
        };
        assert_eq!(layout.revision, 1);
        assert_eq!(layout.tab_id, 1);
        assert_eq!((layout.area_cols, layout.area_rows), (80, 24));
        assert_eq!(
            layout.panes.iter().map(|p| p.id).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(layout.focused_pane_id, 1);
        assert_eq!(layout.unmirrored_pane_ids, [2]);

        let pane_stream_frame::Kind::Render(seed) = next_frame(&mut stream).await else {
            panic!("then the seed");
        };
        assert_eq!(
            (
                seed.pane_id,
                seed.reset,
                seed.cols,
                seed.rows,
                seed.revision
            ),
            (1, true, 40, 10, 1)
        );
        assert_eq!(seed.data, b"seed");
        let pane_stream_frame::Kind::Render(more) = next_frame(&mut stream).await else {
            panic!("then the increment");
        };
        assert_eq!((more.reset, more.cols, more.rows), (false, 0, 0));
        assert_eq!(more.data, b"more");
        let pane_stream_frame::Kind::Gone(gone) = next_frame(&mut stream).await else {
            panic!("then the gone");
        };
        assert_eq!(gone.pane_id, 3);

        // The backend ending its stream ends the RPC cleanly.
        rig.backend.senders.lock().unwrap().clear();
        assert_ended(&mut stream).await;
    }

    #[test]
    fn the_mapper_holds_the_ordering_contract() {
        let mut m = FrameMapper::default();
        let render = |pane_id: u32, seed: bool| {
            PaneStreamItem::Render(PaneStreamRender {
                pane_id,
                data: vec![b'x'],
                seed: seed.then_some(PaneGrid { cols: 10, rows: 5 }),
            })
        };
        let is_frame = |m: &Mapped| matches!(m, Mapped::Frame(_));

        // Nothing renders before a layout.
        assert!(!is_frame(&m.map(render(1, true), None)));
        let [layout, ..] = <[PaneStreamItem; 4]>::try_from(script()).unwrap();
        assert!(is_frame(&m.map(layout, None)));
        // Pane 2 is unmirrored, pane 9 unlisted.
        assert!(!is_frame(&m.map(render(2, true), None)));
        assert!(!is_frame(&m.map(render(9, true), None)));
        // An increment before the first seed is dropped; after it, it passes.
        assert!(!is_frame(&m.map(render(1, false), None)));
        assert!(is_frame(&m.map(render(1, true), None)));
        assert!(is_frame(&m.map(render(1, false), None)));
        // The excluded attach's pane never renders.
        assert!(!is_frame(
            &m.map(render(3, true), Some(PaneRef::terminal(3)))
        ));
        // After a gone, the pane needs a fresh seed.
        assert!(is_frame(&m.map(PaneStreamItem::Gone { pane_id: 1 }, None)));
        assert!(!is_frame(&m.map(render(1, false), None)));
        // Revisions count layouts.
        let [layout, ..] = <[PaneStreamItem; 4]>::try_from(script()).unwrap();
        let Mapped::Frame(f) = m.map(layout, None) else {
            panic!("a layout maps");
        };
        let Some(pane_stream_frame::Kind::Layout(l)) = f.kind else {
            panic!("to a layout frame");
        };
        assert_eq!(l.revision, 2);
    }

    /// A failure mid-stream ends it with the mapped status.
    #[tokio::test]
    async fn a_backend_failure_mid_stream_ends_with_its_status() {
        let rig = rig_with(
            StreamBackend {
                silent: true,
                ..StreamBackend::default()
            },
            BackendKind::Rex,
        );
        let mut stream = rig.open(rw(SESSION)).await.expect("opens");
        rig.backend
            .sender(0)
            .try_send(PaneStreamItem::Failed(PaneStreamError::Unavailable(
                "observer refused".to_owned(),
            )))
            .unwrap();
        let err = next(&mut stream).await.expect("an item").unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_ended(&mut stream).await;
    }

    /// Dropping the RPC stream drops the backend's stream: its sender closes.
    #[tokio::test]
    async fn dropping_the_rpc_stream_cancels_the_backend_stream() {
        let rig = rig();
        let stream = rig.open(rw(SESSION)).await.expect("opens");
        let tx = rig.backend.sender(0);
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), tx.closed())
            .await
            .expect("the backend sees the cancel");
    }

    // ── Tab selection and caps ───────────────────────────────────────────────

    #[tokio::test]
    async fn read_write_tab_selection_and_max_panes_clamp() {
        let mut rig = rig();
        rig.attach("conn-own", SESSION, TOKEN_A, Some(1));
        for (tab_id, exclude, max_panes, tab, cap) in [
            (0, "", 0, PaneStreamTab::Active, 8),
            (5, "", 3, PaneStreamTab::Fixed(5), 3),
            (0, "conn-own", 99, PaneStreamTab::FollowAttach, 16),
            (2, "conn-own", 16, PaneStreamTab::Fixed(2), 16),
        ] {
            let opened = rig
                .open(req(
                    SESSION,
                    tab_id,
                    exclude,
                    max_panes,
                    "",
                    Some(TOKEN_A),
                    false,
                ))
                .await;
            assert!(opened.is_ok(), "tab {tab_id}: {:?}", opened.err());
            let seen = rig.seen();
            let last = seen.last().unwrap();
            assert_eq!((last.tab, last.max_panes), (tab, cap), "tab {tab_id}");
            assert_eq!(last.exclude.is_some(), !exclude.is_empty());
        }
    }

    // ── Read-only rule ───────────────────────────────────────────────────────

    /// A read-only token must name its own attach; without one nothing opens.
    #[tokio::test]
    async fn a_read_only_caller_without_an_attach_is_refused() {
        let rig = rig();
        for tab_id in [0, 1] {
            let Err(err) = rig
                .open(req(SESSION, tab_id, "", 0, "", Some(TOKEN_A), true))
                .await
            else {
                panic!("tab {tab_id}: must be refused");
            };
            assert_eq!(err.code(), Code::PermissionDenied, "{err:?}");
        }
        assert!(rig.seen().is_empty());
    }

    /// A missing read-only extension is treated as read-only (fail closed).
    #[tokio::test]
    async fn an_absent_read_only_flag_fails_closed() {
        let rig = rig();
        let mut r = rw(SESSION);
        r.extensions_mut().remove::<SessionReadOnly>();
        let Err(err) = rig.open(r).await else {
            panic!("an absent flag must not widen to read-write");
        };
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    /// With its attach named, a read-only caller watches that attach's tab: the
    /// backend is told to follow the attach, read-only, whatever tab was asked.
    #[tokio::test]
    async fn a_read_only_caller_follows_its_own_attach() {
        let mut rig = rig();
        rig.attach("conn-ro", SESSION, TOKEN_A, Some(2));
        for tab_id in [0, 1] {
            let mut stream = rig
                .open(req(SESSION, tab_id, "conn-ro", 0, "", Some(TOKEN_A), true))
                .await
                .unwrap_or_else(|e| panic!("tab {tab_id}: {e:?}"));
            assert!(matches!(
                next_frame(&mut stream).await,
                pane_stream_frame::Kind::Layout(_)
            ));
            let seen = rig.seen();
            let last = seen.last().unwrap();
            assert_eq!(last.tab, PaneStreamTab::FollowAttach);
            assert!(last.read_only);
            let pane = *last.exclude.as_ref().unwrap().pane.borrow();
            assert_eq!(pane, Some(PaneRef::terminal(2)));
        }
    }

    /// A read-only caller naming a tab its attach does not show is refused,
    /// as is one whose attach's pane is not known yet; nothing is opened.
    #[tokio::test]
    async fn a_read_only_caller_may_not_name_another_tab() {
        let mut rig = rig();
        rig.attach("conn-ro", SESSION, TOKEN_A, Some(2));
        rig.attach("conn-unknown", SESSION, TOKEN_A, None);
        for (exclude, tab_id) in [("conn-ro", 2), ("conn-ro", 9), ("conn-unknown", 1)] {
            let Err(err) = rig
                .open(req(SESSION, tab_id, exclude, 0, "", Some(TOKEN_A), true))
                .await
            else {
                panic!("{exclude} tab {tab_id}: must be refused");
            };
            assert_eq!(err.code(), Code::PermissionDenied, "{exclude} {tab_id}");
        }
        assert!(rig.seen().is_empty());
    }

    #[test]
    fn read_only_tab_refusal_requires_the_attach_pane_in_that_tab() {
        let layout = LayoutSnapshot {
            tabs: vec![TabSnapshot {
                tab_id: 7,
                panes: vec![PaneSnapshot {
                    id: 3,
                    ..PaneSnapshot::default()
                }],
                ..TabSnapshot::default()
            }],
        };
        assert!(read_only_tab_refusal(&layout, Some(PaneRef::terminal(3)), 7).is_none());
        assert!(read_only_tab_refusal(&layout, Some(PaneRef::terminal(3)), 8).is_some());
        assert!(read_only_tab_refusal(&layout, Some(PaneRef::plugin(3)), 7).is_some());
        assert!(read_only_tab_refusal(&layout, Some(PaneRef::terminal(4)), 7).is_some());
        assert!(read_only_tab_refusal(&layout, None, 7).is_some());
    }

    // ── Exclusion ────────────────────────────────────────────────────────────

    /// An unknown id, another token's attach, an attach of another session and
    /// a caller with no token are all refused alike, before the backend.
    #[tokio::test]
    async fn exclude_connection_id_must_name_a_live_attach_of_the_same_token_and_session() {
        let mut rig = rig();
        rig.attach("conn-b", SESSION, TOKEN_B, Some(1));
        rig.attach("conn-other", "rex:other", TOKEN_A, Some(1));
        rig.attach("conn-a", SESSION, TOKEN_A, Some(1));
        let mut cases = vec![
            req(SESSION, 0, "conn-none", 0, "", Some(TOKEN_A), false),
            req(SESSION, 0, "conn-b", 0, "", Some(TOKEN_A), false),
            req(SESSION, 0, "conn-other", 0, "", Some(TOKEN_A), false),
            req(SESSION, 0, "conn-a", 0, "", None, false),
            req(SESSION, 0, "conn-b", 0, "", Some(TOKEN_A), true),
        ];
        for (i, r) in cases.drain(..).enumerate() {
            let Err(err) = rig.open(r).await else {
                panic!("case {i}: must be refused");
            };
            assert_eq!(err.code(), Code::FailedPrecondition, "case {i}: {err:?}");
            assert!(err.message().contains("reattach required"), "case {i}");
        }
        assert!(rig.seen().is_empty());
        // The caller's own attach is accepted.
        rig.open(req(SESSION, 0, "conn-a", 0, "", Some(TOKEN_A), false))
            .await
            .expect("own attach");
    }

    /// The backend follows the attach: a publish reaches the watch it holds.
    #[tokio::test]
    async fn the_backend_sees_the_excluded_attach_move() {
        let mut rig = rig();
        rig.attach("conn-a", SESSION, TOKEN_A, Some(1));
        let _stream = rig
            .open(req(SESSION, 0, "conn-a", 0, "", Some(TOKEN_A), false))
            .await
            .expect("opens");
        let mut pane = rig.seen()[0].exclude.clone().unwrap().pane;
        rig.env
            .attaches
            .publish_pane("conn-a", Some(PaneRef::terminal(3)));
        tokio::time::timeout(Duration::from_secs(5), pane.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*pane.borrow(), Some(PaneRef::terminal(3)));
    }

    /// When the excluded attach ends, the stream ends with it.
    #[tokio::test]
    async fn the_stream_ends_with_its_excluded_attach() {
        let mut rig = rig_with(
            StreamBackend {
                silent: true,
                ..StreamBackend::default()
            },
            BackendKind::Rex,
        );
        rig.attach("conn-a", SESSION, TOKEN_A, Some(1));
        let mut stream = rig
            .open(req(SESSION, 0, "conn-a", 0, "", Some(TOKEN_A), false))
            .await
            .expect("opens");
        rig.attaches.clear();
        assert_ended(&mut stream).await;
    }

    // ── Replacement ──────────────────────────────────────────────────────────

    /// A second stream with the same instance id under the same token replaces
    /// the first; another token's, or another id's, does not.
    #[tokio::test]
    async fn a_second_stream_of_one_instance_replaces_the_first() {
        let rig = rig_with(
            StreamBackend {
                silent: true,
                ..StreamBackend::default()
            },
            BackendKind::Rex,
        );
        let open = |instance: &str, token: &str| {
            rig.open(req(SESSION, 0, "", 0, instance, Some(token), false))
        };
        let mut first = open("view-1", TOKEN_A).await.unwrap();
        let mut other_token = open("view-1", TOKEN_B).await.unwrap();
        let mut other_view = open("view-2", TOKEN_A).await.unwrap();
        let mut unkeyed = open("", TOKEN_A).await.unwrap();
        let mut second = open("view-1", TOKEN_A).await.unwrap();

        assert_ended(&mut first).await;
        let first_backend = rig.backend.sender(0);
        tokio::time::timeout(Duration::from_secs(5), first_backend.closed())
            .await
            .expect("the replaced stream's backend side is cancelled");

        // Everything else is still open: each receives a frame sent to it.
        for (i, stream) in [
            (1, &mut other_token),
            (2, &mut other_view),
            (3, &mut unkeyed),
            (4, &mut second),
        ] {
            let tx = rig.backend.sender(i);
            for item in script() {
                tx.try_send(item).unwrap();
            }
            assert!(
                matches!(next_frame(stream).await, pane_stream_frame::Kind::Layout(_)),
                "stream {i} is live"
            );
        }
    }

    // ── Token re-check ───────────────────────────────────────────────────────

    #[tokio::test]
    async fn a_revoked_token_ends_the_stream_unauthenticated() {
        let mut rig = rig_with(
            StreamBackend {
                silent: true,
                ..StreamBackend::default()
            },
            BackendKind::Rex,
        );
        rig.env.token_recheck = Duration::from_millis(50);
        let mut stream = rig.open(rw(SESSION)).await.unwrap();
        rig.valid.store(false, Ordering::SeqCst);
        let err = next(&mut stream).await.expect("an item").unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_ended(&mut stream).await;
    }
}
