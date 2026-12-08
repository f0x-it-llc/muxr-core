//! Pane RPC implementations: write, focus, close, new, rename, resize,
//! toggle floating/fullscreen, scroll, and the `GetPaneText` read.

use tonic::{Request, Response, Status};

use crate::cli::BackendKind;
use crate::multiplexer::{
    LayoutSnapshot, PaneRef, PaneTextRead, ResizeDir, ResizeKind as NeutralResizeKind, ScrollDir,
    SplitDirection, UnknownSession, bound_pane_text,
};
use crate::proto::{
    ActionAck as ProtoAck, NewPaneReq, PaneTarget, PaneText, PaneTextReq, RenamePaneReq,
    ResizeKind, ResizePaneReq, ScrollDirection, ScrollReq, ToggleFullscreenReq, WriteToPaneReq,
};

use super::MuxrService;
use super::helpers::{
    CreateRoute, pane_ref, reject_if_read_only, route_create, run_action, session_is_read_only,
    short_conn, try_route_control, validate_display_name,
};
use super::layout::pane_is_client_visible;

/// Upper bound on a single `WriteToPane` payload (1 MiB).  Guards against a
/// client pushing an unbounded write into the session IPC channel.
const MAX_WRITE_TO_PANE_BYTES: usize = 1024 * 1024;

/// How long a routed `TogglePaneFullscreen` waits for the relay's outcome.
/// Covers the relay arm's own live-query bound (`FLOAT_QUERY_TIMEOUT`, 12 s)
/// plus queueing behind other controls, so the relay's own timeout reply
/// normally arrives first.
const TOGGLE_REPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// Turn the relay's reply to a routed `ToggleFullscreen` into the RPC's ack.
///
/// - `Ok(())` → `ok:true` with the routing `info`;
/// - `Err(message)` → `ok:false` with the relay's refusal or failure message
///   (`"pane 20 not found"`, `"pane 27 is a hidden floating pane; …"`);
/// - a cancelled receiver (the relay dropped the command: teardown, or the
///   read-only gate) → `ok:false`, since nothing was applied;
/// - no reply within [`TOGGLE_REPLY_TIMEOUT`] → `ok:false`.
async fn await_toggle_reply(
    reply_rx: tokio::sync::oneshot::Receiver<Result<(), String>>,
    info: String,
) -> ProtoAck {
    let refused = |error: String| ProtoAck {
        ok: false,
        error,
        info: String::new(),
    };
    match tokio::time::timeout(TOGGLE_REPLY_TIMEOUT, reply_rx).await {
        Ok(Ok(Ok(()))) => ProtoAck {
            ok: true,
            error: String::new(),
            info,
        },
        Ok(Ok(Err(message))) => refused(message),
        Ok(Err(_cancelled)) => {
            refused("relay connection dropped the fullscreen toggle before applying it".to_owned())
        }
        Err(_elapsed) => {
            refused("timed out waiting for the relay to apply the fullscreen toggle".to_owned())
        }
    }
}

/// The `GetPaneText` answer for a backend's read: a refusal is `ok:false` with
/// its message; text is bounded by [`bound_pane_text`] for `max_lines`.
fn pane_text_msg(read: PaneTextRead, max_lines: u32) -> PaneText {
    match read {
        PaneTextRead::Refused(error) => PaneText {
            ok: false,
            error,
            ..PaneText::default()
        },
        PaneTextRead::Text(snapshot) => {
            let bounded = bound_pane_text(&snapshot, max_lines);
            PaneText {
                ok: true,
                error: String::new(),
                lines: bounded.lines,
                cols: snapshot.cols,
                rows: snapshot.rows,
                truncated: bounded.truncated,
            }
        }
    }
}

/// Map a backend `pane_text` failure to a client status: an
/// [`UnknownSession`] is `NOT_FOUND`, anything else a terse `INTERNAL`; the
/// cause goes to the log only.
fn pane_text_status(session: &str, err: &anyhow::Error) -> Status {
    if UnknownSession::in_chain(err) {
        log::info!("GetPaneText: session='{session}' names no live session → not_found");
        Status::not_found("session: no such session")
    } else {
        log::warn!("GetPaneText: read failed for '{session}': {err:#}");
        Status::internal("GetPaneText: backend read failed")
    }
}

/// Why a read-only tmux caller may not read `pane`, or `None` when the attach
/// shows it. Fails closed: the pane must be listed in a tab with `active ==
/// true` (the backend re-lists panes afresh, so an unlisted pane may have moved
/// to a background window since this layout), and when that tab is zoomed only
/// the zoomed pane is shown, so its siblings are refused too.
fn read_only_tmux_refusal(layout: &LayoutSnapshot, pane: PaneRef) -> Option<String> {
    let found = layout.tabs.iter().find_map(|t| {
        t.panes
            .iter()
            .find(|p| p.id == pane.id && p.is_plugin == pane.is_plugin)
            .map(|p| (t, p))
    });
    match found {
        Some((tab, p)) if tab.active => (tab.fullscreen_active && !p.is_fullscreen).then(|| {
            format!(
                "pane {} is hidden by the zoomed pane; a read-only token can read only what the attach shows",
                pane.id
            )
        }),
        _ => Some(format!(
            "pane {} is not in the active window; a read-only token can read only the active window",
            pane.id
        )),
    }
}

impl MuxrService {
    // ── Pane text (a read) ────────────────────────────────────────────────────

    /// A bounded plain-text snapshot of one pane. A read, permitted for
    /// read-only tokens like `GetLayout`: the session goes through the same
    /// `resolve_session` check, and a plugin pane, which `GetLayout` never
    /// lists, is refused. Not relay-routed: the backend reads the pane by id
    /// without attaching, moving focus or resizing, on the blocking pool.
    pub(super) async fn get_pane_text_impl(
        &self,
        request: Request<PaneTextReq>,
    ) -> Result<Response<PaneText>, Status> {
        let read_only = session_is_read_only(&request);
        let req = request.into_inner();
        let session_ref = req
            .session
            .ok_or_else(|| Status::invalid_argument("GetPaneText: session is required"))?;
        let (kind, backend, session) =
            crate::multiplexer::resolve_session_kind(&self.backends, &session_ref.session)?;
        let pane = PaneRef {
            id: req.pane_id,
            is_plugin: req.is_plugin,
        };
        // FS3: full connection_id must not appear in info/warn logs.
        log::info!(
            "GetPaneText: session='{session}' pane={pane:?} max_lines={} connection_id={}…",
            req.max_lines,
            short_conn(&session_ref.connection_id)
        );
        if !pane_is_client_visible(pane.is_plugin) {
            return Ok(Response::new(pane_text_msg(
                PaneTextRead::Refused(format!(
                    "pane {} is a plugin pane, which is not readable",
                    pane.id
                )),
                req.max_lines,
            )));
        }
        // A read-only tmux attach cannot change windows (tmux focus is shared),
        // so its viewer sees only the active window (or only its zoomed pane);
        // the text read is held to the same panes. The other backends let a read-only viewer navigate
        // to every pane, so the read discloses nothing an attach does not.
        let active_window_only = read_only && kind == BackendKind::Tmux;
        let bare = session.clone();
        let read = tokio::task::spawn_blocking(move || {
            if active_window_only {
                let layout = backend.query_layout(&bare)?;
                if let Some(refusal) = read_only_tmux_refusal(&layout, pane) {
                    return Ok(PaneTextRead::Refused(refusal));
                }
            }
            backend.pane_text(&bare, pane)
        })
        .await
        .map_err(|e| {
            log::warn!("GetPaneText: read task failed: {e}");
            Status::internal("GetPaneText: read task failed")
        })?
        .map_err(|e| pane_text_status(&session, &e))?;
        let msg = pane_text_msg(read, req.max_lines);
        log::info!(
            "GetPaneText: session='{session}' pane={pane:?} ok={} lines={} truncated={} {}",
            msg.ok,
            msg.lines.len(),
            msg.truncated,
            msg.error
        );
        Ok(Response::new(msg))
    }

    // ── Pane ops (D1) ─────────────────────────────────────────────────────────

    /// Write raw bytes to a specific pane. MUTATING (read-only rejected).
    pub(super) async fn write_to_pane_impl(
        &self,
        request: Request<WriteToPaneReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "WriteToPane")?;
        let req = request.into_inner();
        // Cap payload size to avoid a single RPC pushing an unbounded write into
        // the session IPC channel (review minor).
        if req.data.len() > MAX_WRITE_TO_PANE_BYTES {
            return Err(Status::invalid_argument(format!(
                "WriteToPane: payload {} bytes exceeds the {} byte limit",
                req.data.len(),
                MAX_WRITE_TO_PANE_BYTES
            )));
        }
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("WriteToPane: target is required"))?;
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        log::info!(
            "WriteToPane: session='{session}' pane={pane:?} ({} bytes)",
            req.data.len()
        );
        let data = req.data;
        run_action("WriteToPane", move || {
            backend.write_to_pane(&session, pane, data)
        })
        .await
    }

    /// Focus a specific pane. Allowed for read-only tokens.
    pub(super) async fn focus_pane_impl(
        &self,
        request: Request<PaneTarget>,
    ) -> Result<Response<ProtoAck>, Status> {
        // Focus is a read — no read-only gate. Still thread the caller's
        // read-only status into `try_route_control` (the extension must be
        // read BEFORE `into_inner()` drops it) so a read-only caller with no
        // exact connection_id match is never steered to a co-attached
        // WRITABLE relay via the session fallback.
        let read_only = session_is_read_only(&request);
        let target = request.into_inner();
        let connection_id = target.connection_id.clone();
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        // FS3: full connection_id must not appear in info/warn logs.
        log::info!(
            "FocusPane: session='{session}' pane={pane:?} connection_id={}…",
            short_conn(&connection_id)
        );
        log::debug!("FocusPane: session='{session}' pane={pane:?} connection_id='{connection_id}'");
        // Route through the live relay client if attached, so focus applies to
        // the rendering client (and re-points the single-pane sub).
        // connection_id targets the exact relay that sent the request.
        // RelayControl::FocusPane carries the neutral PaneRef directly (P1.03).
        // Option C: route with the opaque id the client echoed (target.session),
        // which is what the control registry stores — not the stripped bare name.
        if let Some(resp) = try_route_control(
            &self.control,
            &target.session,
            &connection_id,
            read_only,
            crate::relay::RelayControl::FocusPane(pane),
        ) {
            log::info!("FocusPane: routed via relay client (session='{session}')");
            return Ok(resp);
        }
        run_action("FocusPane", move || backend.focus_pane(&session, pane)).await
    }

    /// Close a specific pane. MUTATING (read-only rejected).
    pub(super) async fn close_pane_impl(
        &self,
        request: Request<PaneTarget>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "ClosePane")?;
        let target = request.into_inner();
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        log::info!("ClosePane: session='{session}' pane={pane:?}");
        run_action("ClosePane", move || backend.close_pane(&session, pane)).await
    }

    /// Open a new pane; the new pane id surfaces in `ActionAck.info`. MUTATING.
    ///
    /// With a `connection_id` naming the caller's live relay, the pane is created
    /// THROUGH that relay (`route_create`): on herdr it splits that connection's
    /// attached pane without moving herdr's focus, and the connection's stream
    /// follows the new pane (`info` = `terminal_<id>`). A non-empty id naming no
    /// live relay fails closed on herdr. An empty id, or a backend whose relay
    /// cannot create (zellij), takes the ephemeral backend path below — today's
    /// behaviour, which on herdr splits whatever pane herdr has focused.
    pub(super) async fn new_pane_impl(
        &self,
        request: Request<NewPaneReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "NewPane")?;
        let req = request.into_inner();
        let (backend, session) = self.resolve_session(&req.session)?;
        let floating = req.floating;
        // SplitDirection: 0 = UNSPECIFIED (and any unknown value) → None (the
        // backend's own placement).
        let direction: Option<SplitDirection> = match req.direction {
            1 => Some(SplitDirection::Right),
            2 => Some(SplitDirection::Down),
            _ => None,
        };
        if floating && direction.is_some() {
            return Ok(Response::new(ProtoAck {
                ok: false,
                error: "NewPane: a floating pane takes no split direction".to_owned(),
                info: String::new(),
            }));
        }
        let pane_name = if req.pane_name.is_empty() {
            None
        } else {
            validate_display_name(&req.pane_name, "pane")?;
            Some(req.pane_name)
        };
        // FS3: full connection_id must not appear in info/warn logs.
        log::info!(
            "NewPane: session='{session}' floating={floating} name={pane_name:?} \
             direction={direction:?} connection_id={}…",
            short_conn(&req.connection_id)
        );
        let routed_name = pane_name.clone();
        if let CreateRoute::Answered(ack) = route_create(
            &self.control,
            &req.session,
            &req.connection_id,
            backend.supports_relay_create(),
            "NewPane",
            move |reply| crate::relay::RelayControl::NewPane {
                floating,
                name: routed_name,
                direction,
                reply,
            },
            |view| format!("terminal_{}", view.pane.id),
        )
        .await
        {
            log::info!(
                "NewPane: routed via relay client (session='{session}') ok={} {}",
                ack.ok,
                ack.error
            );
            return Ok(Response::new(ack));
        }
        run_action("NewPane", move || {
            backend.new_pane(&session, floating, pane_name, direction)
        })
        .await
    }

    /// Rename a specific pane. MUTATING (read-only rejected).
    pub(super) async fn rename_pane_impl(
        &self,
        request: Request<RenamePaneReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "RenamePane")?;
        let req = request.into_inner();
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("RenamePane: target is required"))?;
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        let name = req.name;
        // An empty name is allowed here (resets the pane to its default title);
        // only bound/sanitise a non-empty client string.
        if !name.is_empty() {
            validate_display_name(&name, "pane")?;
        }
        log::info!("RenamePane: session='{session}' pane={pane:?} name='{name}'");
        run_action("RenamePane", move || {
            backend.rename_pane(&session, pane, name)
        })
        .await
    }

    /// Resize a specific pane. MUTATING (read-only rejected).
    pub(super) async fn resize_pane_impl(
        &self,
        request: Request<ResizePaneReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "ResizePane")?;
        let req = request.into_inner();
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("ResizePane: target is required"))?;
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;

        // Convert proto ResizeKind → neutral ResizeKind.
        let resize_kind = match ResizeKind::try_from(req.resize) {
            Ok(ResizeKind::Decrease) => NeutralResizeKind::Decrease,
            _ => NeutralResizeKind::Increase,
        };
        // ResizeDirection: 0 = UNSPECIFIED → None (uniform resize).
        let resize_dir: Option<ResizeDir> = match req.direction {
            1 => Some(ResizeDir::Left),
            2 => Some(ResizeDir::Right),
            3 => Some(ResizeDir::Up),
            4 => Some(ResizeDir::Down),
            _ => None,
        };
        log::info!(
            "ResizePane: session='{session}' pane={pane:?} resize={resize_kind:?} \
             dir={resize_dir:?}"
        );
        run_action("ResizePane", move || {
            backend.resize_pane(&session, pane, resize_kind, resize_dir)
        })
        .await
    }

    /// Toggle a pane between floating and embedded. MUTATING (read-only rejected).
    pub(super) async fn toggle_pane_floating_impl(
        &self,
        request: Request<PaneTarget>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "TogglePaneFloating")?;
        let target = request.into_inner();
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        log::info!("TogglePaneFloating: session='{session}' pane={pane:?}");
        run_action("TogglePaneFloating", move || {
            backend.toggle_pane_floating(&session, pane)
        })
        .await
    }

    /// Toggle fullscreen for a pane. MUTATING (read-only rejected).
    pub(super) async fn toggle_pane_fullscreen_impl(
        &self,
        request: Request<ToggleFullscreenReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "TogglePaneFullscreen")?;
        // Read BEFORE `into_inner()` drops the extension. See the routing note
        // below for why this is the real value and not a literal `false`.
        let read_only = session_is_read_only(&request);
        let req = request.into_inner();
        let target = req
            .target
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("TogglePaneFullscreen: missing target"))?;
        let connection_id = target.connection_id.clone();
        let pane = pane_ref(target);
        let (backend, session) = self.resolve_session(&target.session)?;
        // Bug 2c: forward the client's floating hint so the relay can skip a
        // synchronous IPC query on its hot path. Only trust the hint when the
        // caller explicitly attests it via `has_floating_hint` — proto3 bools
        // default to false, so an all-false hint from a target-only request must
        // NOT be read as "definitely tiled" (that would mis-route a floating
        // pane). Without the flag we pass `None`, and the relay runs the live
        // query as a safety net.
        let hint = if req.has_floating_hint {
            Some(crate::relay::FloatingHint {
                target_is_floating: req.target_is_floating,
                floating_visible: req.floating_visible,
                target_is_focused_floating: req.target_is_focused_floating,
            })
        } else {
            None
        };
        // FS3: full connection_id must not appear in info/warn logs.
        log::info!(
            "TogglePaneFullscreen: session='{session}' pane={pane:?} hint={hint:?} \
             connection_id={}…",
            short_conn(&connection_id)
        );
        log::debug!(
            "TogglePaneFullscreen: session='{session}' pane={pane:?} hint={hint:?} \
             connection_id='{connection_id}'"
        );
        // Route through the live relay client if attached so the fullscreen
        // toggle applies to the *rendering* client (is_cli_client:false).
        // connection_id targets the exact relay that sent the request.
        // RelayControl::ToggleFullscreen carries the neutral PaneRef directly (P1.03).
        // Option C: route with the opaque id the client echoed (target.session) —
        // what the control registry stores — not the stripped bare name.
        // `reject_if_read_only` above already denies a read-only or
        // absent-extension caller, so in practice `read_only` is false here.
        // Pass the real value rather than a literal anyway: hardcoding `false`
        // asserts "writable caller" with no link to that gate, so removing or
        // relaxing the gate would silently restore the writable-session
        // fallback for a read-only caller, with nothing to catch it.
        //
        // The relay REPLIES with the toggle's outcome: it refuses an unknown or
        // hidden floating pane (and a live query that failed) without sending
        // any action, and that refusal must reach the caller as ok:false — a
        // fire-and-forget ok:true would tell the app a toggle happened.
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if let Some(resp) = try_route_control(
            &self.control,
            &target.session,
            &connection_id,
            read_only,
            crate::relay::RelayControl::ToggleFullscreen {
                pane,
                hint,
                reply: Some(reply_tx),
            },
        ) {
            let routed = resp.into_inner();
            if !routed.ok {
                // Fail-closed routing ack (no matching connection): nothing was
                // queued, so there is no reply to wait for.
                return Ok(Response::new(routed));
            }
            let ack = await_toggle_reply(reply_rx, routed.info).await;
            log::info!(
                "TogglePaneFullscreen: routed via relay client (session='{session}') ok={} {}",
                ack.ok,
                ack.error
            );
            return Ok(Response::new(ack));
        }
        run_action("TogglePaneFullscreen", move || {
            backend.toggle_pane_fullscreen(&session, pane)
        })
        .await
    }

    // ── Scroll (D2) ───────────────────────────────────────────────────────────

    /// Scroll a specific pane. Allowed for read-only tokens.
    pub(super) async fn scroll_pane_impl(
        &self,
        request: Request<ScrollReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        // NOTE: scroll is explicitly allowed for read-only tokens — no gate here.
        let req = request.into_inner();
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("ScrollPane: target is required"))?;
        let pane = pane_ref(&target);
        let (backend, session) = self.resolve_session(&target.session)?;
        let dir = match ScrollDirection::try_from(req.direction) {
            Ok(ScrollDirection::Down) => ScrollDir::Down,
            Ok(ScrollDirection::ToTop) => ScrollDir::ToTop,
            Ok(ScrollDirection::ToBottom) => ScrollDir::ToBottom,
            Ok(ScrollDirection::PageUp) => ScrollDir::PageUp,
            Ok(ScrollDirection::PageDown) => ScrollDir::PageDown,
            Ok(ScrollDirection::HalfPageUp) => ScrollDir::HalfPageUp,
            Ok(ScrollDirection::HalfPageDown) => ScrollDir::HalfPageDown,
            // Up = 0 (default) and anything unrecognised → Up
            _ => ScrollDir::Up,
        };
        log::info!("ScrollPane: session='{session}' pane={pane:?} dir={dir:?}");
        run_action("ScrollPane", move || {
            backend.scroll_pane(&session, pane, dir)
        })
        .await
    }
}

// ── Unit tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    //! Paired read-only-gate tests for the RPC un-gate (read-only→explorer, Phase
    //! 1): every mutating pane RPC — INCLUDING `ResizePane`, which an earlier
    //! round of this card wrongly un-gated — stays refused for a read-only
    //! session token. `resize_pane_impl` has no relay/connection-scoped routing:
    //! it calls straight through to the session-scoped backend, so it mutates
    //! the shared tab layout every attached client renders, not just the
    //! caller's own view. `ScrollPane` is unaffected by this card (no relay
    //! routing at all) and is not re-tested here. A weakened trust boundary
    //! without a paired test is Critical per `docs/REVIEW_FOCUS.md`.
    //!
    //! `FocusPane` has no read-only *gate* (unaffected there), but a later
    //! round (the caller-isolation fix) changed its relay *routing*: a
    //! read-only caller must route ONLY to that caller's own relay (exact
    //! `connection_id` match) and must never fall back to a co-attached
    //! WRITABLE relay, nor fall through to the ephemeral backend path — see the
    //! `focus_pane_read_only_caller_*` tests below.
    //!
    //! None of the gate-only tests below need to resolve a real session or
    //! backend: the read-only gate is the very first thing each handler
    //! checks, so a default [`MuxrService`] (zellij backend, never reached) is
    //! enough. The `FocusPane` routing tests never reach the real backend
    //! either — every scenario they cover resolves inside `try_route_control`
    //! before `run_action` would be called.

    use tokio::sync::mpsc;
    use tonic::{Code, Request};

    use crate::auth::SessionReadOnly;
    use crate::grpc::MuxrService;
    use crate::proto::{
        NewPaneReq, PaneTarget, RenamePaneReq, ResizeKind, ResizePaneReq, ToggleFullscreenReq,
        WriteToPaneReq,
    };
    use crate::relay::{ControlEntry, RelayControl};

    fn service() -> MuxrService {
        MuxrService::new()
    }

    fn pane_target() -> PaneTarget {
        PaneTarget {
            session: "zellij:test".to_owned(),
            pane_id: 1,
            is_plugin: false,
            connection_id: String::new(),
        }
    }

    fn resize_req(read_only: bool) -> Request<ResizePaneReq> {
        let mut req = Request::new(ResizePaneReq {
            target: Some(pane_target()),
            resize: ResizeKind::Increase as i32,
            direction: 0,
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn write_req(read_only: bool) -> Request<WriteToPaneReq> {
        let mut req = Request::new(WriteToPaneReq {
            target: Some(pane_target()),
            data: b"x".to_vec(),
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn pane_target_req(read_only: bool) -> Request<PaneTarget> {
        let mut req = Request::new(pane_target());
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn new_pane_req(read_only: bool) -> Request<NewPaneReq> {
        let mut req = Request::new(NewPaneReq {
            session: "zellij:test".to_owned(),
            floating: false,
            pane_name: String::new(),
            connection_id: String::new(),
            direction: 0,
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn rename_pane_req(read_only: bool) -> Request<RenamePaneReq> {
        let mut req = Request::new(RenamePaneReq {
            target: Some(pane_target()),
            name: "renamed".to_owned(),
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn toggle_fullscreen_req(read_only: bool) -> Request<ToggleFullscreenReq> {
        let mut req = Request::new(ToggleFullscreenReq {
            target: Some(pane_target()),
            target_is_floating: false,
            floating_visible: false,
            target_is_focused_floating: false,
            has_floating_hint: false,
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    const READ_ONLY_MESSAGE: &str =
        "session token is read-only — mutating operations are not allowed";

    // ─── POSITIVE: FocusPane routing for a read-only caller ──────────────────

    /// A read-only caller whose OWN relay is live (exact `connection_id`
    /// match) is routed to it and succeeds — FocusPane is genuinely usable
    /// for read-only navigation, not merely un-gated.
    #[tokio::test]
    async fn focus_pane_read_only_caller_with_exact_connection_id_routes_to_own_relay() {
        let service = service();
        let (tx, mut rx) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-self".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx,
                read_only: true,
                view_only: false,
            },
        );

        let mut req = Request::new(PaneTarget {
            session: "zellij:test".to_owned(),
            pane_id: 5,
            is_plugin: false,
            connection_id: "conn-self".to_owned(),
        });
        req.extensions_mut().insert(SessionReadOnly(true));

        let ack = service
            .focus_pane_impl(req)
            .await
            .expect("FocusPane must not be rejected by the read-only gate")
            .into_inner();

        assert!(ack.ok, "exact own-relay match must succeed: {}", ack.error);
        match rx.try_recv() {
            Ok(RelayControl::FocusPane(pane)) => assert_eq!(pane.id, 5),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    /// The single most important property this card establishes: a read-only
    /// caller that omits `connection_id` must never be routed to a co-attached
    /// WRITABLE relay on the same session (that would move a DIFFERENT
    /// client's view — the exact isolation violation relay routing exists to
    /// prevent), and must not silently succeed via the ephemeral backend path
    /// either.
    #[tokio::test]
    async fn focus_pane_read_only_caller_without_connection_id_never_reaches_a_co_attached_writable_relay()
     {
        let service = service();
        let (tx_rw, mut rx_rw) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-other-writer".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx_rw,
                read_only: false,
                view_only: false,
            },
        );

        let mut req = Request::new(PaneTarget {
            session: "zellij:test".to_owned(),
            pane_id: 5,
            is_plugin: false,
            connection_id: String::new(), // absent — read-only caller
        });
        req.extensions_mut().insert(SessionReadOnly(true));

        let ack = service
            .focus_pane_impl(req)
            .await
            .expect("FocusPane must not be rejected by the read-only gate")
            .into_inner();

        assert!(
            !ack.ok,
            "must fail closed rather than route to a sibling relay"
        );
        assert!(
            ack.error.contains("reattach required"),
            "error: {}",
            ack.error
        );
        assert!(
            rx_rw.try_recv().is_err(),
            "the co-attached writable relay must NOT receive FocusPane routed from a \
             read-only caller with no connection_id"
        );
    }

    /// Read-write behaviour is untouched: with a co-attached read-only relay
    /// present but no writable relay, a read-write caller's session fallback
    /// still finds nothing and returns `None` from `try_route_control` (the
    /// pre-existing Issue B contract, unit-tested directly in
    /// `helpers.rs::fallback_returns_none_when_only_read_only_relay_exists`);
    /// at the RPC layer that surfaces as routing being skipped, i.e. FocusPane
    /// still reaches the same route as `read_only=false` did before this
    /// card — proven directly on `try_route_control` rather than re-exercised
    /// here against the real backend (see `helpers.rs` for the full
    /// read-write no-regression coverage this card names).
    #[tokio::test]
    async fn focus_pane_read_write_caller_with_exact_connection_id_routes_to_own_relay() {
        let service = service();
        let (tx, mut rx) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-rw-self".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx,
                read_only: false,
                view_only: false,
            },
        );

        let mut req = Request::new(PaneTarget {
            session: "zellij:test".to_owned(),
            pane_id: 9,
            is_plugin: false,
            connection_id: "conn-rw-self".to_owned(),
        });
        req.extensions_mut().insert(SessionReadOnly(false));

        let ack = service
            .focus_pane_impl(req)
            .await
            .expect("FocusPane must not be rejected by the read-only gate")
            .into_inner();

        assert!(ack.ok, "exact own-relay match must succeed: {}", ack.error);
        match rx.try_recv() {
            Ok(RelayControl::FocusPane(pane)) => assert_eq!(pane.id, 9),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    // ─── NEGATIVE: every mutating pane RPC stays refused ─────────────────────

    #[tokio::test]
    async fn write_to_pane_still_rejects_a_read_only_session() {
        let err = service()
            .write_to_pane_impl(write_req(true))
            .await
            .expect_err("WriteToPane must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    #[tokio::test]
    async fn close_pane_still_rejects_a_read_only_session() {
        let err = service()
            .close_pane_impl(pane_target_req(true))
            .await
            .expect_err("ClosePane must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    #[tokio::test]
    async fn new_pane_still_rejects_a_read_only_session() {
        let err = service()
            .new_pane_impl(new_pane_req(true))
            .await
            .expect_err("NewPane must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    #[tokio::test]
    async fn rename_pane_still_rejects_a_read_only_session() {
        let err = service()
            .rename_pane_impl(rename_pane_req(true))
            .await
            .expect_err("RenamePane must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    /// `resize_pane_impl` has no relay/connection-scoped routing — it calls
    /// straight through to the session-scoped backend, mutating the shared tab
    /// layout every attached client renders — so a read-only session must not
    /// reach it. (Re-added by rework round 1: a prior round of this card wrongly
    /// un-gated ResizePane on the mistaken premise that it was view-only.)
    #[tokio::test]
    async fn resize_pane_still_rejects_a_read_only_session() {
        let err = service()
            .resize_pane_impl(resize_req(true))
            .await
            .expect_err("ResizePane must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    #[tokio::test]
    async fn toggle_pane_floating_still_rejects_a_read_only_session() {
        let err = service()
            .toggle_pane_floating_impl(pane_target_req(true))
            .await
            .expect_err("TogglePaneFloating must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    #[tokio::test]
    async fn toggle_pane_fullscreen_still_rejects_a_read_only_session() {
        let err = service()
            .toggle_pane_fullscreen_impl(toggle_fullscreen_req(true))
            .await
            .expect_err("TogglePaneFullscreen must stay refused for read-only sessions");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
    }

    // ─── TogglePaneFullscreen: the relay's reply becomes the ack ─────────────

    /// Register a writable relay `conn-fs` on `zellij:test`; returns its
    /// control receiver.
    fn relay_for_toggle(service: &MuxrService) -> mpsc::UnboundedReceiver<RelayControl> {
        let (tx, rx) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-fs".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx,
                read_only: false,
                view_only: false,
            },
        );
        rx
    }

    fn routed_toggle_req(pane_id: u32) -> Request<ToggleFullscreenReq> {
        let mut req = Request::new(ToggleFullscreenReq {
            target: Some(PaneTarget {
                session: "zellij:test".to_owned(),
                pane_id,
                is_plugin: false,
                connection_id: "conn-fs".to_owned(),
            }),
            target_is_floating: false,
            floating_visible: false,
            target_is_focused_floating: false,
            has_floating_hint: false,
        });
        req.extensions_mut().insert(SessionReadOnly(false));
        req
    }

    /// Play the relay: take the routed toggle and answer it with `outcome`
    /// (`None` drops the reply unanswered, as a tearing-down relay would).
    fn answer_toggle(
        mut rx: mpsc::UnboundedReceiver<RelayControl>,
        outcome: Option<Result<(), String>>,
    ) -> tokio::task::JoinHandle<u32> {
        tokio::spawn(async move {
            match rx.recv().await {
                Some(RelayControl::ToggleFullscreen { pane, reply, .. }) => {
                    let reply = reply.expect("the RPC must attach a reply channel");
                    if let Some(outcome) = outcome {
                        reply.send(outcome).unwrap();
                    }
                    pane.id
                }
                other => panic!("unexpected command: {other:?}"),
            }
        })
    }

    /// A read-write caller's toggle addressed to the connection_id of its own
    /// view-only relay is routed to that relay: view-only restricts the attach's
    /// stream, not the credential's unary rights.
    #[tokio::test]
    async fn toggle_pane_fullscreen_routes_to_a_view_only_relay_of_a_read_write_caller() {
        let service = service();
        let (tx, rx) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-fs".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx,
                read_only: false,
                view_only: true,
            },
        );
        let relay = answer_toggle(rx, Some(Ok(())));
        let ack = service
            .toggle_pane_fullscreen_impl(routed_toggle_req(4))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.ok, "routed toggle must succeed: {}", ack.error);
        assert!(ack.info.contains("routed via relay client"), "{}", ack.info);
        assert_eq!(relay.await.unwrap(), 4);
    }

    /// A toggle addressed to a view-only relay whose backend sender refuses it
    /// (tmux, rex) answers ok:false with the relay's message, never ok:true.
    #[tokio::test]
    async fn toggle_pane_fullscreen_on_a_view_only_relay_whose_sender_refuses_answers_ok_false() {
        let service = service();
        let (tx, rx) = mpsc::unbounded_channel::<RelayControl>();
        service.control.insert(
            "conn-fs".to_owned(),
            ControlEntry {
                session: "zellij:test".to_owned(),
                sender: tx,
                read_only: false,
                view_only: true,
            },
        );
        let relay = answer_toggle(
            rx,
            Some(Err("read-only attach: fullscreen refused".to_owned())),
        );
        let ack = service
            .toggle_pane_fullscreen_impl(routed_toggle_req(4))
            .await
            .expect("a refusal is an ack, not a Status")
            .into_inner();
        assert!(!ack.ok);
        assert_eq!(ack.error, "read-only attach: fullscreen refused");
        assert_eq!(relay.await.unwrap(), 4);
    }

    /// A relay refusal (unknown pane / hidden floating pane) reaches the
    /// caller as `ok:false` with the relay's message — not a routed `ok:true`.
    #[tokio::test]
    async fn toggle_pane_fullscreen_relay_refusal_answers_ok_false() {
        let service = service();
        let relay = answer_toggle(
            relay_for_toggle(&service),
            Some(Err("pane 20 not found".to_owned())),
        );
        let ack = service
            .toggle_pane_fullscreen_impl(routed_toggle_req(20))
            .await
            .expect("a refusal is an ack, not a Status")
            .into_inner();
        assert!(!ack.ok);
        assert_eq!(ack.error, "pane 20 not found");
        assert_eq!(relay.await.unwrap(), 20);
    }

    #[tokio::test]
    async fn toggle_pane_fullscreen_applied_by_relay_answers_ok_true() {
        let service = service();
        let relay = answer_toggle(relay_for_toggle(&service), Some(Ok(())));
        let ack = service
            .toggle_pane_fullscreen_impl(routed_toggle_req(4))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.ok, "applied toggle must succeed: {}", ack.error);
        assert!(ack.info.contains("routed via relay client"), "{}", ack.info);
        assert_eq!(relay.await.unwrap(), 4);
    }

    /// The relay dropped the command without answering: nothing was applied,
    /// so the caller must not be told it was.
    #[tokio::test]
    async fn toggle_pane_fullscreen_unanswered_by_relay_answers_ok_false() {
        let service = service();
        let relay = answer_toggle(relay_for_toggle(&service), None);
        let ack = service
            .toggle_pane_fullscreen_impl(routed_toggle_req(4))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.ok);
        assert!(ack.error.contains("dropped"), "{}", ack.error);
        relay.await.unwrap();
    }

    // ─── NewPane: routed through the caller's relay ──────────────────────────
    //
    // The bug: on herdr a NewPane split whatever pane herdr had focused (often
    // a DESKTOP client's), in that client's space, and focused it. With the
    // caller's connection_id it now acts on the caller's relay only.

    use std::sync::Arc;

    use crate::cli::BackendKind;
    use crate::grpc::helpers::create_test_support::{
        HERDR, MULTIBYTE_ID, RecordingCreates, ZELLIJ, answer_create, created,
        created_not_attached, evaluate_log_arguments, relay,
    };
    use crate::grpc::helpers::{CREATE_OUTCOME_UNKNOWN, CREATED_NOT_ATTACHED};
    use crate::multiplexer::CreateOutcomeUnknown;

    fn new_pane_on(session: &str, connection_id: &str, read_only: bool) -> Request<NewPaneReq> {
        new_pane_directed(session, connection_id, read_only, false, 0)
    }

    fn new_pane_directed(
        session: &str,
        connection_id: &str,
        read_only: bool,
        floating: bool,
        direction: i32,
    ) -> Request<NewPaneReq> {
        let mut req = Request::new(NewPaneReq {
            session: session.to_owned(),
            floating,
            pane_name: "build".to_owned(),
            connection_id: connection_id.to_owned(),
            direction,
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    /// A live connection_id: the create goes to THAT relay (never a co-attached
    /// one), never reaches the backend's focus-following path, and the ack names
    /// the new pane the relay now renders.
    #[tokio::test]
    async fn new_pane_with_a_live_connection_id_is_created_through_that_relay() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let mut desktop_side = relay(&service, "conn-a", HERDR, false);
        let caller = answer_create(
            relay(&service, "conn-b", HERDR, false),
            Some(Ok(created("ws-b", 7, 42))),
        );

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-b", false))
            .await
            .expect("a routed create is an ack")
            .into_inner();

        assert!(ack.ok, "routed create must succeed: {}", ack.error);
        assert_eq!(ack.info, "terminal_42", "the ack names the new pane");
        assert_eq!(
            caller.await.unwrap(),
            "NewPane floating=false name=Some(\"build\")"
        );
        assert!(
            backend.calls().is_empty(),
            "a routed create must not also take the backend path: {:?}",
            backend.calls()
        );
        assert!(
            desktop_side.try_recv().is_err(),
            "a co-attached relay must never receive another connection's create"
        );
    }

    /// RIGHT and DOWN reach the legacy backend call with the matching direction.
    #[tokio::test]
    async fn new_pane_direction_reaches_the_legacy_backend_call() {
        for (wire, expected) in [(1, "Right"), (2, "Down")] {
            let backend = Arc::new(RecordingCreates::default());
            let service =
                crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
            let ack = service
                .new_pane_impl(new_pane_directed(HERDR, "", false, false, wire))
                .await
                .expect("the backend path answers an ack")
                .into_inner();
            assert!(ack.ok);
            assert_eq!(
                backend.calls(),
                vec![format!(
                    "new_pane herdr floating=false name=Some(\"build\") direction={expected}"
                )]
            );
        }
    }

    /// RIGHT and DOWN reach the routed RelayControl with the matching direction.
    #[tokio::test]
    async fn new_pane_direction_reaches_the_routed_relay_control() {
        for (wire, expected) in [(1, "Right"), (2, "Down")] {
            let backend = Arc::new(RecordingCreates::default());
            let service =
                crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
            let caller = answer_create(
                relay(&service, "conn-b", HERDR, false),
                Some(Ok(created("ws-b", 7, 42))),
            );
            let ack = service
                .new_pane_impl(new_pane_directed(HERDR, "conn-b", false, false, wire))
                .await
                .expect("a routed create is an ack")
                .into_inner();
            assert!(ack.ok, "{}", ack.error);
            assert_eq!(
                caller.await.unwrap(),
                format!("NewPane floating=false name=Some(\"build\") direction={expected}")
            );
            assert!(backend.calls().is_empty());
        }
    }

    /// A floating pane with a direction is refused before any backend call.
    #[tokio::test]
    async fn new_pane_floating_with_a_direction_is_refused_without_a_backend_call() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let _attached = relay(&service, "conn-b", HERDR, false);
        let ack = service
            .new_pane_impl(new_pane_directed(HERDR, "conn-b", false, true, 1))
            .await
            .expect("a refusal is an ack")
            .into_inner();
        assert!(!ack.ok);
        assert!(ack.error.contains("floating"), "{}", ack.error);
        assert!(backend.calls().is_empty());
    }

    /// A read-only caller is rejected before the direction is even looked at.
    #[tokio::test]
    async fn new_pane_read_only_with_a_direction_is_still_rejected_first() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let err = service
            .new_pane_impl(new_pane_directed(HERDR, "", true, true, 1))
            .await
            .expect_err("read-only must be rejected");
        assert_eq!(err.code(), Code::PermissionDenied);
        assert!(backend.calls().is_empty());
    }

    /// An empty connection_id is today's request: the backend path, unchanged,
    /// and no relay is asked — even with relays attached.
    #[tokio::test]
    async fn new_pane_with_an_empty_connection_id_takes_the_backend_path_unchanged() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let mut attached = relay(&service, "conn-a", HERDR, false);

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "", false))
            .await
            .expect("the backend path answers an ack")
            .into_inner();

        assert!(ack.ok);
        assert_eq!(
            backend.calls(),
            vec!["new_pane herdr floating=false name=Some(\"build\")".to_owned()]
        );
        assert_eq!(
            ack.info, "backend new_pane herdr floating=false name=Some(\"build\")",
            "the backend's own ack is forwarded verbatim"
        );
        assert!(attached.try_recv().is_err(), "no relay is asked");
    }

    /// A non-empty connection_id naming no live relay fails closed on herdr:
    /// nothing is created, and no other relay is steered.
    #[tokio::test]
    async fn new_pane_with_a_stale_connection_id_fails_closed_on_herdr() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let mut live = relay(&service, "conn-live", HERDR, false);

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-gone", false))
            .await
            .expect("a refusal is an ack, not a Status")
            .into_inner();

        assert!(!ack.ok);
        assert_eq!(ack.error, "reattach required (no matching connection)");
        assert!(backend.calls().is_empty(), "nothing may be created");
        assert!(live.try_recv().is_err(), "no other relay may be steered");
    }

    /// The read-only gate still runs first: a read-only token naming its own
    /// live relay is refused before anything is routed or created.
    #[tokio::test]
    async fn new_pane_read_only_with_a_live_relay_is_refused_before_routing() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let mut own = relay(&service, "conn-ro", HERDR, true);

        let err = service
            .new_pane_impl(new_pane_on(HERDR, "conn-ro", true))
            .await
            .expect_err("NewPane must stay refused for read-only sessions");

        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), READ_ONLY_MESSAGE);
        assert!(own.try_recv().is_err());
        assert!(backend.calls().is_empty());
    }

    /// zellij has no relay-routed create, and the handler knows it from the
    /// backend's capability alone: a create carrying a LIVE connection_id sends
    /// nothing to that relay (so a busy relay loop cannot delay or fail it) and
    /// takes the backend path it always took.
    #[tokio::test]
    async fn new_pane_on_zellij_with_a_live_connection_id_skips_the_relay() {
        let backend = Arc::new(RecordingCreates::zellij());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Zellij, &backend);
        let mut zellij_relay = relay(&service, "conn-z", ZELLIJ, false);

        let ack = service
            .new_pane_impl(new_pane_on(ZELLIJ, "conn-z", false))
            .await
            .unwrap()
            .into_inner();

        assert!(ack.ok);
        assert_eq!(
            backend.calls(),
            vec!["new_pane test floating=false name=Some(\"build\")".to_owned()]
        );
        assert!(
            zellij_relay.try_recv().is_err(),
            "nothing may be sent to a relay that cannot create"
        );
    }

    /// zellij: a stale connection_id is not fail-closed (session names are a
    /// real discriminator there) — the backend path, as today.
    #[tokio::test]
    async fn new_pane_on_zellij_with_a_stale_connection_id_takes_the_backend_path() {
        let backend = Arc::new(RecordingCreates::zellij());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Zellij, &backend);

        let ack = service
            .new_pane_impl(new_pane_on(ZELLIJ, "conn-gone", false))
            .await
            .unwrap()
            .into_inner();

        assert!(ack.ok);
        assert_eq!(backend.calls().len(), 1);
    }

    /// A create the relay tried and failed answers ok:false with the cause, and
    /// is never retried down the backend's focus-following path.
    #[tokio::test]
    async fn new_pane_relay_failure_answers_ok_false_without_a_backend_retry() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let caller = answer_create(
            relay(&service, "conn-b", HERDR, false),
            Some(Err(anyhow::anyhow!("herdr refused pane.split: no room"))),
        );

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-b", false))
            .await
            .unwrap()
            .into_inner();

        caller.await.unwrap();
        assert!(!ack.ok);
        assert!(ack.error.contains("no room"), "{}", ack.error);
        assert!(backend.calls().is_empty());
    }

    /// A herdr relay that drops the request (teardown) created nothing: ok:false.
    #[tokio::test]
    async fn new_pane_unanswered_by_a_herdr_relay_answers_ok_false() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let caller = answer_create(relay(&service, "conn-b", HERDR, false), None);

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-b", false))
            .await
            .unwrap()
            .into_inner();

        caller.await.unwrap();
        assert!(!ack.ok);
        assert!(ack.error.contains("dropped"), "{}", ack.error);
        assert!(backend.calls().is_empty());
    }

    /// The split landed but the re-attach to it failed: the ack must say the
    /// pane EXISTS — `info` names it exactly as a success would, the error
    /// carries the stable prefix — so a client never retries into a duplicate.
    #[tokio::test]
    async fn new_pane_created_but_not_attached_names_the_created_pane() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let caller = answer_create(
            relay(&service, "conn-b", HERDR, false),
            Some(Ok(created_not_attached("ws-b", 7, 42))),
        );

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-b", false))
            .await
            .unwrap()
            .into_inner();

        caller.await.unwrap();
        assert!(!ack.ok, "the connection did not follow the pane");
        assert_eq!(ack.info, "terminal_42", "the created pane, success format");
        assert!(ack.error.starts_with(CREATED_NOT_ATTACHED), "{}", ack.error);
        assert!(backend.calls().is_empty(), "never created a second time");
    }

    /// A create whose call broke off mid-flight cannot say whether the pane
    /// exists: the ack says the outcome is unknown, never that nothing happened.
    #[tokio::test]
    async fn new_pane_with_an_unknown_outcome_says_so() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let caller = answer_create(
            relay(&service, "conn-b", HERDR, false),
            Some(Err(anyhow::Error::new(CreateOutcomeUnknown {
                op: "NewPane",
                cause: "herdr pane.split call broke off: read timed out".to_owned(),
            }))),
        );

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, "conn-b", false))
            .await
            .unwrap()
            .into_inner();

        caller.await.unwrap();
        assert!(!ack.ok);
        assert!(
            ack.error.starts_with(CREATE_OUTCOME_UNKNOWN),
            "{}",
            ack.error
        );
        assert!(backend.calls().is_empty());
    }

    // ─── GetPaneText ─────────────────────────────────────────────────────────

    use std::sync::Mutex;
    use std::time::Duration;

    use crate::multiplexer::{
        ActionAck, DualHandle, LayoutSnapshot, MuxBackend, PaneRef, PaneTextRead, PaneTextSnapshot,
        ResizeDir, ResizeKind as NeutralResizeKind, ScrollDir, UnknownSession,
    };
    use crate::proto::{PaneTextReq, SessionRef};

    /// A backend that reads pane text: `text` for pane 1, a refusal for any
    /// other, an unknown session for session `gone`. Records each read.
    #[derive(Debug, Default)]
    struct TextBackend {
        text: String,
        layout: LayoutSnapshot,
        reads: Mutex<Vec<(String, PaneRef)>>,
    }

    impl TextBackend {
        fn with_text(text: String) -> Self {
            Self {
                text,
                ..Self::default()
            }
        }

        /// Two windows: pane 1 in the active one, pane 2 in the other.
        fn with_two_windows(text: String) -> Self {
            let tab = |tab_id: u64, active: bool, pane: u32| crate::multiplexer::TabSnapshot {
                tab_id,
                active,
                panes: vec![crate::multiplexer::PaneSnapshot {
                    id: pane,
                    ..Default::default()
                }],
                ..Default::default()
            };
            Self {
                text,
                layout: LayoutSnapshot {
                    tabs: vec![tab(0, true, 1), tab(1, false, 2)],
                },
                ..Self::default()
            }
        }

        fn reads(&self) -> Vec<(String, PaneRef)> {
            self.reads.lock().unwrap().clone()
        }
    }

    impl MuxBackend for TextBackend {
        fn supports_pane_text(&self) -> bool {
            true
        }
        fn pane_text(&self, session: &str, pane: PaneRef) -> anyhow::Result<PaneTextRead> {
            self.reads.lock().unwrap().push((session.to_owned(), pane));
            if session == "gone" {
                return Err(anyhow::Error::new(UnknownSession::new(session)));
            }
            Ok(if pane.id == 1 || pane.id == 2 {
                PaneTextRead::Text(PaneTextSnapshot {
                    text: self.text.clone(),
                    cols: 120,
                    rows: 40,
                    clipped: false,
                })
            } else {
                PaneTextRead::Refused(format!("pane {} is not in session '{session}'", pane.id))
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
            _: NeutralResizeKind,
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
        fn query_layout(&self, _: &str) -> anyhow::Result<LayoutSnapshot> {
            Ok(self.layout.clone())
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
            "text-stub".to_owned()
        }
    }

    fn text_service(backend: &Arc<TextBackend>) -> MuxrService {
        MuxrService::with_backends(crate::multiplexer::BackendSet::single(
            BackendKind::Tmux,
            Arc::clone(backend) as Arc<dyn MuxBackend>,
        ))
    }

    fn pane_text_req(
        session: &str,
        pane_id: u32,
        is_plugin: bool,
        max_lines: u32,
        read_only: bool,
    ) -> Request<PaneTextReq> {
        let mut req = Request::new(PaneTextReq {
            session: Some(SessionRef {
                session: session.to_owned(),
                connection_id: String::new(),
                space_id: String::new(),
            }),
            pane_id,
            is_plugin,
            max_lines,
        });
        req.extensions_mut().insert(SessionReadOnly(read_only));
        req
    }

    fn numbered(n: usize) -> String {
        (1..=n).map(|i| format!("line {i}\n")).collect()
    }

    /// A read-only token may read: the answer is the pane's last 40 lines
    /// (max_lines 0), with the backend's size, and the read names the bare
    /// session and the pane.
    #[tokio::test]
    async fn get_pane_text_answers_a_read_only_caller_with_the_last_40_lines() {
        let backend = Arc::new(TextBackend::with_two_windows(numbered(100)));
        let service = text_service(&backend);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 0, true))
            .await
            .expect("a read is permitted for read-only tokens")
            .into_inner();
        assert!(text.ok, "{}", text.error);
        assert_eq!(text.lines.len(), 40);
        assert_eq!(text.lines[0], "line 61");
        assert_eq!(text.lines[39], "line 100");
        assert!(text.truncated);
        assert_eq!((text.cols, text.rows), (120, 40));
        assert_eq!(backend.reads(), [("work".to_owned(), PaneRef::terminal(1))]);
    }

    fn two_window_service(kind: BackendKind) -> (Arc<TextBackend>, MuxrService) {
        let backend = Arc::new(TextBackend::with_two_windows(numbered(3)));
        let service = MuxrService::with_backends(crate::multiplexer::BackendSet::single(
            kind,
            Arc::clone(&backend) as Arc<dyn MuxBackend>,
        ));
        (backend, service)
    }

    /// A read-only tmux caller is refused a pane outside the active window,
    /// without the pane being read.
    #[tokio::test]
    async fn get_pane_text_refuses_a_read_only_tmux_caller_a_pane_in_another_window() {
        let (backend, service) = two_window_service(BackendKind::Tmux);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 2, false, 0, true))
            .await
            .expect("a refusal is an answer")
            .into_inner();
        assert!(!text.ok);
        assert!(text.error.contains("active window"), "{}", text.error);
        assert!(text.lines.is_empty());
        assert!(backend.reads().is_empty());
    }

    /// A read-only tmux caller reads a pane of the active window.
    #[tokio::test]
    async fn get_pane_text_answers_a_read_only_tmux_caller_for_the_active_window() {
        let (_backend, service) = two_window_service(BackendKind::Tmux);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 0, true))
            .await
            .unwrap()
            .into_inner();
        assert!(text.ok, "{}", text.error);
        assert_eq!(text.lines.len(), 3);
    }

    /// A tmux service whose layout is one active window, `zoomed` or not, with
    /// pane 1 (the zoomed one when set) and pane 2 beside it.
    fn zoom_service(zoomed: bool) -> (Arc<TextBackend>, MuxrService) {
        let pane = |id: u32, is_fullscreen: bool| crate::multiplexer::PaneSnapshot {
            id,
            is_fullscreen,
            ..Default::default()
        };
        let backend = Arc::new(TextBackend {
            text: numbered(3),
            layout: LayoutSnapshot {
                tabs: vec![crate::multiplexer::TabSnapshot {
                    tab_id: 0,
                    active: true,
                    fullscreen_active: zoomed,
                    panes: vec![pane(1, zoomed), pane(2, false)],
                    ..Default::default()
                }],
            },
            ..TextBackend::default()
        });
        let service = MuxrService::with_backends(crate::multiplexer::BackendSet::single(
            BackendKind::Tmux,
            Arc::clone(&backend) as Arc<dyn MuxBackend>,
        ));
        (backend, service)
    }

    /// A read-only tmux caller is refused a pane the layout does not list: the
    /// backend re-lists panes, so it may sit in a background window by now.
    #[tokio::test]
    async fn get_pane_text_refuses_a_read_only_tmux_caller_an_unlisted_pane() {
        let (backend, service) = two_window_service(BackendKind::Tmux);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 9, false, 0, true))
            .await
            .expect("a refusal is an answer")
            .into_inner();
        assert!(!text.ok);
        assert!(text.error.contains("active window"), "{}", text.error);
        assert!(backend.reads().is_empty());
    }

    /// With the active window zoomed a read-only tmux caller reads only the
    /// zoomed pane; its sibling is refused unread.
    #[tokio::test]
    async fn get_pane_text_limits_a_read_only_tmux_caller_to_the_zoomed_pane() {
        let (backend, service) = zoom_service(true);
        let zoomed = service
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 0, true))
            .await
            .unwrap()
            .into_inner();
        assert!(zoomed.ok, "{}", zoomed.error);
        let sibling = service
            .get_pane_text_impl(pane_text_req("tmux:work", 2, false, 0, true))
            .await
            .unwrap()
            .into_inner();
        assert!(!sibling.ok);
        assert!(sibling.error.contains("zoomed"), "{}", sibling.error);
        assert_eq!(backend.reads().len(), 1, "the sibling was read");
    }

    /// A read-write caller reads the sibling of a zoomed pane; an unzoomed
    /// window shows a read-only caller every pane.
    #[tokio::test]
    async fn get_pane_text_zoom_does_not_affect_other_callers() {
        let (_backend, service) = zoom_service(true);
        let rw = service
            .get_pane_text_impl(pane_text_req("tmux:work", 2, false, 0, false))
            .await
            .unwrap()
            .into_inner();
        assert!(rw.ok, "{}", rw.error);
        let (_backend, service) = zoom_service(false);
        let ro = service
            .get_pane_text_impl(pane_text_req("tmux:work", 2, false, 0, true))
            .await
            .unwrap()
            .into_inner();
        assert!(ro.ok, "{}", ro.error);
    }

    /// A read-write tmux caller reads a pane of any window.
    #[tokio::test]
    async fn get_pane_text_answers_a_read_write_tmux_caller_for_another_window() {
        let (_backend, service) = two_window_service(BackendKind::Tmux);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 2, false, 0, false))
            .await
            .unwrap()
            .into_inner();
        assert!(text.ok, "{}", text.error);
    }

    /// A read-only caller on another backend is unchanged: any window reads.
    #[tokio::test]
    async fn get_pane_text_leaves_a_read_only_non_tmux_caller_unchanged() {
        for (kind, session) in [
            (BackendKind::Zellij, "zellij:work"),
            (BackendKind::Rex, "rex:work"),
        ] {
            let (_backend, service) = two_window_service(kind);
            let text = service
                .get_pane_text_impl(pane_text_req(session, 2, false, 0, true))
                .await
                .unwrap()
                .into_inner();
            assert!(text.ok, "{session}: {}", text.error);
        }
    }

    /// max_lines is clamped to 200, and a short pane is not truncated.
    #[tokio::test]
    async fn get_pane_text_clamps_max_lines() {
        let backend = Arc::new(TextBackend::with_text(numbered(300)));
        let service = text_service(&backend);
        let text = service
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 5000, false))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(text.lines.len(), 200);
        assert!(text.truncated);

        let backend = Arc::new(TextBackend::with_text(numbered(3)));
        let text = text_service(&backend)
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 10, false))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(text.lines, ["line 1", "line 2", "line 3"]);
        assert!(!text.truncated);
    }

    /// A long line is cut to 512 bytes on the wire.
    #[tokio::test]
    async fn get_pane_text_cuts_long_lines() {
        let backend = Arc::new(TextBackend::with_text(format!("{}\n", "é".repeat(400))));
        let text = text_service(&backend)
            .get_pane_text_impl(pane_text_req("tmux:work", 1, false, 0, false))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(text.lines.len(), 1);
        assert_eq!(text.lines[0].len(), 512);
        assert!(text.truncated);
    }

    /// A backend without pane text answers ok:false with the `unsupported:`
    /// prefix, not a status.
    #[tokio::test]
    async fn get_pane_text_on_a_backend_without_support_is_unsupported() {
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);
        let text = service
            .get_pane_text_impl(pane_text_req(HERDR, 1, false, 0, false))
            .await
            .expect("unsupported is an answer, not a status")
            .into_inner();
        assert!(!text.ok);
        assert!(
            text.error
                .starts_with(crate::multiplexer::PANE_TEXT_UNSUPPORTED),
            "{}",
            text.error
        );
        assert!(text.lines.is_empty());
    }

    /// A plugin pane, which GetLayout never lists, is refused before the
    /// backend is asked.
    #[tokio::test]
    async fn get_pane_text_refuses_a_plugin_pane_without_reading() {
        let backend = Arc::new(TextBackend::with_text(numbered(3)));
        let text = text_service(&backend)
            .get_pane_text_impl(pane_text_req("tmux:work", 1, true, 0, false))
            .await
            .unwrap()
            .into_inner();
        assert!(!text.ok);
        assert!(text.error.contains("plugin"), "{}", text.error);
        assert!(backend.reads().is_empty());
    }

    /// The backend's refusal (a pane the session does not hold) is ok:false
    /// with its message.
    #[tokio::test]
    async fn get_pane_text_passes_a_backend_refusal_through() {
        let backend = Arc::new(TextBackend::with_text(numbered(3)));
        let text = text_service(&backend)
            .get_pane_text_impl(pane_text_req("tmux:work", 7, false, 0, false))
            .await
            .unwrap()
            .into_inner();
        assert!(!text.ok);
        assert_eq!(text.error, "pane 7 is not in session 'work'");
    }

    /// The session goes through the same checks GetLayout's does: an unknown
    /// backend prefix, a backend this server does not drive, a malformed name,
    /// a missing session; and an unknown session is NOT_FOUND.
    #[tokio::test]
    async fn get_pane_text_applies_the_session_checks() {
        let backend = Arc::new(TextBackend::with_text(numbered(3)));
        let service = text_service(&backend);
        for (session, code) in [
            ("nope:work", Code::InvalidArgument),
            ("zellij:work", Code::NotFound),
            ("tmux:../etc", Code::InvalidArgument),
            ("tmux:gone", Code::NotFound),
        ] {
            let err = service
                .get_pane_text_impl(pane_text_req(session, 1, false, 0, false))
                .await
                .expect_err(session);
            assert_eq!(err.code(), code, "{session}: {err:?}");
        }
        let mut req = pane_text_req("tmux:work", 1, false, 0, false);
        req.get_mut().session = None;
        let err = service.get_pane_text_impl(req).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(
            backend.reads(),
            [("gone".to_owned(), PaneRef::terminal(1))],
            "only the well-formed session reached the backend"
        );
    }

    /// A client-supplied connection_id whose 8th byte sits inside a multibyte
    /// character is logged (truncated) on both the request and the fail-closed
    /// path; neither may panic.
    #[tokio::test]
    async fn new_pane_with_a_multibyte_connection_id_does_not_panic() {
        evaluate_log_arguments();
        let backend = Arc::new(RecordingCreates::default());
        let service =
            crate::grpc::helpers::create_test_support::service(BackendKind::Herdr, &backend);

        let ack = service
            .new_pane_impl(new_pane_on(HERDR, MULTIBYTE_ID, false))
            .await
            .expect("a refusal is an ack")
            .into_inner();

        assert!(!ack.ok);
        assert_eq!(ack.error, "reattach required (no matching connection)");
        assert!(backend.calls().is_empty());
    }
}
