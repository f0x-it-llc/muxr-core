//! Tokio inbound task: drives the gRPC ClientFrame stream → IPC sender.

use std::sync::Arc;

use futures::StreamExt;
use tonic::Streaming;

use tokio::sync::mpsc;

use crate::multiplexer::{
    CreateOutcome, CreateOutcomeUnknown, CreateUnsupported, CreatedView, FullscreenHint,
    MuxBackend, MuxMouseKind, MuxSender, PaneFullscreenContext, PaneRef,
};
use crate::proto::{ClientFrame, MouseInput, MouseKind, client_frame};

use super::reader::ShutdownGuard;
use super::types::{
    AttachLease, ControlRegistry, CreateReply, FLOAT_QUERY_TIMEOUT, FloatingHint, InFlightQuery,
    MAX_INPUT_FRAME_BYTES, QueryReply, QueryTx, RelayControl, RelayViewState,
    TOKEN_RECHECK_INTERVAL, ToggleFullscreenReply, ViewStateRegistry,
};

/// How often the inbound loop checks whether the reader thread has exited.
/// Bounds how long a relay whose response side already ended lingers.
const READER_EXIT_POLL: std::time::Duration = std::time::Duration::from_millis(250);

// ─── inbound_loop ─────────────────────────────────────────────────────────────

/// Inbound loop — runs as a tokio task; owns the [`ShutdownGuard`] so the
/// reader thread is torn down when this returns (stream end or error).
///
/// Enforces two security invariants while the stream is live:
///
/// - **The read-only boundary:** a read-only token may change what THIS viewer
///   looks at, and how big its own viewport is — never session content, and never
///   the layout structure every client on the tab shares.
///
///   Two flags, two meanings. `read_only` (the credential's, widened by a
///   view-only attach) gates this attach's own client stream: `Input` and
///   non-wheel `Mouse` frames. `credential_read_only` alone gates the routed
///   controls: the gate uses the credential, so a view-only attach on a
///   read-write credential still carries out a routed ToggleFullscreen or
///   create. It does so with its OWN backend client, which is opened read-only:
///   creates apply where the backend supports them, fullscreen applies on
///   zellij and herdr, and tmux and rex refuse it (the caller gets that failure,
///   never a success). The session-scoped fallback in `try_route_control`
///   skips view-only relays, so only an exact `connection_id` reaches one.
///
///   *Applied for read-only:* the focus, tab-switch and space-switch controls
///   routed in from the unary RPCs ([`read_only_denies`] is the whole list, in one
///   exhaustive match), `Resize` frames, and wheel-class `Mouse` frames. Attach
///   geometry and the attach resume hint are the viewer's own too, and
///   [`attach_relay`] takes both from the client on either tier.
///
///   *Dropped for read-only:* `Input` frames — the bytes land in the focused
///   pane's application — every non-wheel mouse class, which lands there exactly
///   the same way, `ToggleFullscreen`, which rewrites the layout the whole tab
///   sees, and the `NewPane` / `NewTab` / `CreateSpace` creates, which add
///   structure every client sees. On teardown a read-only relay still wakes its reader with
///   `ClientExited` rather than a resize nudge ([`ShutdownGuard`]).
/// - **Major H (token re-validation):** the bearer token is re-checked every
///   [`TOKEN_RECHECK_INTERVAL`]; on revocation/expiry/error the loop breaks,
///   dropping the guard and tearing the whole attach down.
///
/// It also leaves the loop — through the same teardown as a client-closed
/// stream — when a later attach with the same token and `client_instance_id`
/// evicts this one ([`AttachLease::evicted`]); an attach with no instance id
/// holds an inert lease and is never evicted.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn inbound_loop(
    mut inbound: Streaming<ClientFrame>,
    mut sender: Box<dyn MuxSender>,
    // The multiplexer backend — used for the hint-less `ToggleFullscreen`
    // fallback query (`pane_is_floating_with_visibility`). Cheap to clone (`Arc`).
    backend: Arc<dyn MuxBackend>,
    guard: ShutdownGuard,
    session: String,
    // Process-unique id minted at attach time; used as the registry key for
    // both `control` and `view_state` so concurrent relays on the same session
    // each own a distinct slot (fixes the multi-client misroute bug).
    connection_id: String,
    // Stream-side flag: the credential's read-only status widened by a view-only
    // attach. Gates `Input` and non-wheel `Mouse` frames only.
    read_only: bool,
    // The credential's own read-only status. Gates the routed controls
    // ([`gate_control`]); a view-only attach on a read-write credential does not
    // set it, so routed unary operations keep the credential's rights.
    credential_read_only: bool,
    // The grid this relay attached with (rows, cols) — updated by Resize
    // frames; bounds inbound mouse coordinates to this client's own viewport.
    attach_grid: (u16, u16),
    token: Option<String>,
    // Decrements the session's attached-client count when this task ends
    // (any exit path); also told the new size on every Resize frame.
    client_guard: crate::client_count::ClientGuard,
    // Control commands from the unary GoToTab/FocusPane RPCs, routed through
    // this rendering client (is_cli_client:false). Registry used for teardown
    // deregistration.
    mut control_rx: mpsc::UnboundedReceiver<RelayControl>,
    control: ControlRegistry,
    // Held for potential future sole-client gating; not required by the current
    // toggle logic (floating visibility queried live from zellij; tiled uses parity toggle).
    _clients: crate::client_count::SessionClients,
    // FX-QUERY: channel to the render thread carrying in-flight layout queries.
    // The QueryLayout arm hands the query off and returns — it never awaits.
    query_tx: QueryTx,
    // B-FOCUS: per-connection relay view state registry.
    view_state: ViewStateRegistry,
    // Attach eviction (`AttachReq.client_instance_id`): resolves `evicted()`
    // when a successor attach supersedes this one. Dropped with this task,
    // which deregisters the key only if it still points at this relay.
    attach_lease: AttachLease,
) {
    // The guard lives for the body of this task; on any exit path its Drop
    // signals + joins the reader thread.
    let _guard = guard;
    // Declared AFTER `_guard`, so it drops FIRST: on every exit path the
    // backend's receiver learns the relay is ending the stream itself before the
    // guard nudges the reader awake (herdr then runs no pane-exit probe).
    let _teardown = RelayTeardown(sender.relay_teardown_flag());

    // FX-QUERY: monotonic sequence id stamped on each layout query so the render
    // thread can order/replace and so logs are correlatable.
    let mut next_query_seq: u64 = 0;

    // Note: the floating fill-vs-hide decision is derived fully from live zellij
    // state (`focused_floating` + `floating_visible` from the ListPanes/ListTabs
    // query below) — there is no in-process fullscreen/fill tracker (M4 fix).

    let (mut grid_rows, mut grid_cols) = attach_grid;

    let mut recheck = tokio::time::interval(TOKEN_RECHECK_INTERVAL);
    // The first tick fires immediately; skip re-validating right after the
    // layer already validated at open.
    recheck.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    recheck.tick().await;

    // Reader-exit watch: the reader thread ends the response side on its own
    // (backend stream closed, session Exit, outbound receiver dropped) while
    // the client may keep its request side open. Nothing else here would
    // notice, so poll the thread handle and tear down like a closed stream.
    let mut reader_watch = tokio::time::interval(READER_EXIT_POLL);
    reader_watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            // ── Reader ended: the response stream is already over ────────────
            // Same teardown as a client-closed stream: registry cleanup below,
            // then the guard's drop joins the (already finished) thread, which
            // returns immediately.
            _ = reader_watch.tick() => {
                if _guard.reader_finished() {
                    log::info!(
                        "relay inbound [{session}]: reader thread exited — tearing down stream"
                    );
                    break;
                }
            }

            // ── Attach eviction: a newer attach of this client view took over ─
            // Leave the loop exactly as a client-closed stream does: registry
            // cleanup below, then the guard's drop stops + joins the reader,
            // which ends the outbound stream and detaches the backend client.
            _ = attach_lease.evicted() => {
                if let Some(key) = attach_lease.key() {
                    log::info!(
                        "relay inbound [{session}]: connection_id={}… evicted by a newer \
                         attach of instance {} — tearing down stream",
                        &connection_id[..connection_id.len().min(8)],
                        key.redacted_instance_id()
                    );
                }
                break;
            }

            // ── Major H: periodic bearer re-validation ───────────────────────
            _ = recheck.tick() => {
                if !revalidate_token(token.as_deref(), &session).await {
                    log::warn!(
                        "relay inbound [{session}]: token no longer valid — tearing down stream"
                    );
                    break;
                }
            }

            // ── Control commands routed through this rendering client ──────────
            // Each arm forwards one action as this client (is_cli_client:false)
            // so the tab/pane switch / fullscreen toggle targets the rendering
            // client deterministically.
            // The control half of the read-only boundary is applied ONCE, in
            // `gate_control`, before the match — so every arm below runs
            // identically on both tiers and none of them re-checks `read_only`.
            cmd = control_rx.recv() => { match gate_control(cmd, credential_read_only, &session) {
                Some(RelayControl::SwitchTab(tab_id)) => {
                    log::trace!("relay inbound [{session}]: SwitchTab({tab_id})");
                    // Blocking control op (herdr: JSON-API resolution + a full
                    // release-then-reconnect handshake) → blocking pool, per
                    // the MuxSender contract. See run_sender_op.
                    let (returned, res) =
                        run_sender_op(sender, move |s| s.go_to_tab(tab_id)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: SwitchTab op panicked — \
                                 tearing down stream"
                            );
                            break;
                        }
                    }
                    if let Err(e) = res {
                        log::warn!("relay inbound [{session}]: SwitchTab send failed: {e:#}");
                    } else {
                        // Update relay view state: active tab is now tab_id.
                        // focused_pane becomes None (we don't know which pane
                        // is focused in the new tab until a FocusPane follows).
                        // Key by connection_id (unique per relay) so concurrent
                        // relays on the same session each update their own slot.
                        // Updated only AFTER the action is sent, on either tier,
                        // so get_layout never reports a switch that never happened.
                        if let Some(mut entry) = view_state.get_mut(&connection_id) {
                            entry.state.active_tab = Some(tab_id);
                            entry.state.focused_pane = None;
                        }
                    }
                }
                Some(RelayControl::FocusPane(pane)) => {
                    // Blocking control op (herdr: pane-registry resolution +
                    // release-then-reconnect) → blocking pool.
                    let (returned, res) =
                        run_sender_op(sender, move |s| s.focus_pane(pane)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: FocusPane op panicked — \
                                 tearing down stream"
                            );
                            break;
                        }
                    }
                    if let Err(e) = res {
                        log::warn!("relay inbound [{session}]: FocusPane send failed: {e:#}");
                    } else {
                        // B-FOCUS: track focused pane for this relay client — on
                        // either tier, and only after the action was sent, so
                        // get_layout reports the pane this relay actually focuses.
                        // Key by connection_id so concurrent relays each update their own slot.
                        //
                        // The focus move may have switched tabs (zellij
                        // focus_pane_with_id → go_to_tab) and this arm does no
                        // layout read, so the tracked tab is marked unknown
                        // rather than left stale: the next fullscreen
                        // resolution locates the focused pane in its live read,
                        // and get_layout derives the tab from it.
                        if let Some(mut entry) = view_state.get_mut(&connection_id) {
                            entry.state.focused_pane = Some(pane);
                            entry.state.active_tab = None;
                        }
                    }
                }
                Some(RelayControl::SwitchSpace { workspace_id, reply }) => {
                    // herdr Spaces (Option A; Decision 2 — per-connection view).
                    // Applied on both tiers like SwitchTab + replied like
                    // QueryLayout (the gRPC handler awaits the ack before refreshing
                    // layout). switch_space re-points THIS relay's wire stream at the
                    // target space's focused pane via the same blocking control path
                    // go_to_tab uses (bounded by HerdrControl's 3 s per-call timeout),
                    // with NO daemon-global workspace.focus — which is why a viewer
                    // may make the move: nobody else's view follows it.
                    //
                    // Blocking control op (herdr: focused-pane resolution +
                    // release-then-reconnect) → blocking pool.
                    let ws = workspace_id.clone();
                    let (returned, result) =
                        run_sender_op(sender, move |s| s.switch_space(&ws)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: SwitchSpace op panicked — \
                                 tearing down stream"
                            );
                            let _ = reply.send(Err(anyhow::anyhow!(
                                "SwitchSpace op panicked; stream torn down"
                            )));
                            break;
                        }
                    }
                    match &result {
                        Ok(()) => {
                            // New space → this relay's tracked active tab and
                            // focused pane are now unknown until the next
                            // GetLayout/FocusPane. Reset both so get_layout does
                            // not apply a stale override from the old space.
                            // Record the new workspace_id as this relay's current
                            // space so the gRPC GetSpaces handler can mark it
                            // connection-active (the daemon-global focus is left
                            // untouched, so the backend-reported active won't
                            // reflect this per-connection switch).
                            if let Some(mut entry) = view_state.get_mut(&connection_id) {
                                entry.state.active_tab = None;
                                entry.state.focused_pane = None;
                                entry.state.current_space = Some(workspace_id.clone());
                            }
                        }
                        Err(e) => log::warn!(
                            "relay inbound [{session}]: SwitchSpace('{workspace_id}') \
                             failed: {e:#}"
                        ),
                    }
                    let _ = reply.send(result);
                }
                Some(RelayControl::ToggleFullscreen { pane, hint, reply }) => {
                    // A read-only token never reaches here: `read_only_denies`
                    // dropped this control above, because fullscreen rewrites the
                    // layout every client on the tab sees.
                    //
                    // `toggle_fullscreen_once` first drops a command whose RPC
                    // already gave up (closed reply receiver: nothing sent),
                    // then resolves the target (client hint or live query).
                    // It REFUSES, without sending anything, an unknown pane, a
                    // hidden floating pane, and an exit or floating hide whose
                    // tab is not — or cannot be shown to be — this relay's
                    // own tab: both act on the relay client's ACTIVE tab, not
                    // on the named pane. Otherwise it sends the backend's
                    // action sequence (no focus move when the target is
                    // already this relay's tracked focus). Every outcome is
                    // replied so the gRPC handler answers ok:false on a
                    // refusal instead of a fire-and-forget ok:true.
                    //
                    // This relay's own tracked view tells the resolution which
                    // tab THIS client has active (zellij's per-tab `active` is a
                    // union across clients and never decides). Copied out so no
                    // registry guard is held across the await below.
                    let relay_view = view_state
                        .get(&connection_id)
                        .map(|entry| RelayTabView::of(&entry.state))
                        .unwrap_or_default();
                    let outcome = toggle_fullscreen_once(
                        &mut *sender,
                        &backend,
                        &session,
                        pane,
                        hint,
                        relay_view,
                        reply.as_ref(),
                    )
                    .await;
                    if let Ok(applied) = &outcome {
                        // The relay updates its OWN view state from the SAME
                        // resolved toggle (key by connection_id so concurrent
                        // relays each update their own slot):
                        //   - hide path → focus is handed back to an untracked
                        //     tiled pane → None; the tab it was verified on stays
                        //     tracked (ToggleFloatingPanes does not move tabs);
                        //   - exit path (tab already fullscreen) → no focus move
                        //     was sent, so the tracked pane is left as it was;
                        //   - fill / enter path → this client now focuses `pane`,
                        //     on the target's tab (unknown for a client hint).
                        // The tracked tab is evidence only after this
                        // connection's own move landed (`RelayTabView`).
                        if let Some(mut entry) = view_state.get_mut(&connection_id) {
                            record_applied_toggle(&mut entry.state, pane, applied);
                        }
                    }
                    if let Some(reply) = reply {
                        // The receiver may be gone (RPC timed out) — harmless.
                        let _ = reply.send(outcome.map(|_| ()));
                    }
                }

                // B-QUERY (BE-LAYOUT; FX-QUERY redesign): route a layout query
                // over this relay's existing persistent connection. This
                // eliminates the ephemeral AttachClient that query_session opens
                // for each GetLayout poll, stopping both the per-client focus/tab
                // union pollution and the pane-frame flicker caused by
                // attach/detach churn.
                //
                // CRITICAL (FX-QUERY): this arm NEVER awaits. The render thread
                // exclusively owns recv() and so is the only place a Log can be
                // seen — so it also owns reply-fulfillment. We:
                //   1. stamp a monotonic seq,
                //   2. hand InFlightQuery { seq, reply, … } to the render thread,
                //   3. send ListTabs THEN ListPanes,
                //   4. return immediately.
                // The render thread captures the two Logs (tabs then panes) and
                // fulfills `reply`. The single timeout bound is RELAY_QUERY_TIMEOUT
                // in grpc.rs; on timeout it drops the receiver and the render
                // thread retires the slot. Awaiting here would block input
                // forwarding + the bearer recheck for up to the full query budget
                // — exactly the select-loop block this redesign removes.
                Some(RelayControl::QueryLayout { reply }) => {
                    let seq = next_query_seq;
                    next_query_seq = next_query_seq.wrapping_add(1);
                    handle_query_layout(&mut *sender, &query_tx, reply, seq, &session);
                }

                // The relay-routed create verbs. A read-only token never reaches
                // these: `read_only_denies` drops them (each creates a pane, tab
                // or space every client sees). Each runs its blocking create +
                // release-then-reconnect on the blocking pool (as SwitchSpace
                // does), records where it left this connection, and replies —
                // a `CreateUnsupported` reply sends the RPC down the ephemeral
                // backend path (zellij).
                Some(RelayControl::NewPane { floating, name, direction, reply }) => {
                    let (returned, result) =
                        run_sender_op(sender, move |s| s.new_pane(floating, name, direction)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: NewPane op panicked — \
                                 tearing down stream"
                            );
                            let _ = reply.send(Err(op_died("NewPane")));
                            break;
                        }
                    }
                    finish_create("NewPane", result, reply, &view_state, &connection_id, &session);
                }
                Some(RelayControl::NewTab { name, reply }) => {
                    let (returned, result) =
                        run_sender_op(sender, move |s| s.new_tab(name)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: NewTab op panicked — \
                                 tearing down stream"
                            );
                            let _ = reply.send(Err(op_died("NewTab")));
                            break;
                        }
                    }
                    finish_create("NewTab", result, reply, &view_state, &connection_id, &session);
                }
                Some(RelayControl::CreateSpace { label, reply }) => {
                    let (returned, result) =
                        run_sender_op(sender, move |s| s.create_space(label)).await;
                    match returned {
                        Some(s) => sender = s,
                        None => {
                            log::error!(
                                "relay inbound [{session}]: CreateSpace op panicked — \
                                 tearing down stream"
                            );
                            let _ = reply.send(Err(op_died("CreateSpace")));
                            break;
                        }
                    }
                    finish_create(
                        "CreateSpace",
                        result,
                        reply,
                        &view_state,
                        &connection_id,
                        &session,
                    );
                }

                None => {
                    // Nothing to route: either every sender was dropped (registry
                    // entry already gone or being replaced) or `gate_control` just
                    // dropped a command outside the read-only boundary. (Loop
                    // continues on other arms.)
                }
            }
            // Every move of this attach's pane is a routed control, so this is
            // the one place it can change: tell any WatchPanes stream that
            // excludes this attach where it is now.
            publish_attached_pane(&*sender, &view_state, &connection_id);
            }

            // ── Inbound client frames ────────────────────────────────────────
            next = inbound.next() => match next {
                Some(Ok(frame)) => match frame.kind {
                    Some(client_frame::Kind::Input(bytes)) => {
                        handle_input_frame(&mut *sender, bytes, read_only, &session);
                    }
                    Some(client_frame::Kind::Resize(r)) => {
                        // Applied on both tiers: a resize changes the size of the
                        // grid THIS client renders — a phone rotating or opening
                        // its keyboard — which is the viewer's own viewport, not
                        // session content. Floored the same as attach-time
                        // geometry (`super::clamp_dim`), via [`floored_resize`]:
                        // a live Resize frame is the repeatable path, so a
                        // degenerate `1×1` sent here at will — not just once at
                        // attach — is the real lever for shrinking the tab out
                        // from under every other client.
                        let (rows, cols) = floored_resize(&r);
                        if let Err(e) = sender.send_resize(rows, cols) {
                            log::warn!("relay inbound [{session}]: resize send failed: {e:#}");
                        } else {
                            // Track the new grid for mouse bound checks.
                            grid_rows = rows;
                            grid_cols = cols;
                            client_guard.set_size(rows, cols);
                        }
                    }
                    Some(client_frame::Kind::Mouse(m)) => {
                        handle_mouse_frame(
                            &mut *sender,
                            &m,
                            read_only,
                            grid_rows,
                            grid_cols,
                            &session,
                        );
                    }
                    Some(client_frame::Kind::Attach(_)) => {
                        log::warn!(
                            "relay inbound [{session}]: unexpected second AttachReq — ignoring"
                        );
                    }
                    None => {
                        log::warn!("relay inbound [{session}]: ClientFrame with no kind — ignoring");
                    }
                },
                Some(Err(e)) => {
                    log::info!("relay inbound [{session}]: stream error (client gone): {e}");
                    break;
                }
                None => {
                    log::info!("relay inbound [{session}]: stream ended (client detached)");
                    break;
                }
            }
        }
    }
    // Deregister this relay's control channel + view state so stale unary RPCs /
    // GetLayouts stop routing here.
    //
    // Because entries are keyed by connection_id (process-unique per relay),
    // removing by connection_id is always safe: we can ONLY ever remove our OWN
    // entry — a newer attach for the same session has a DIFFERENT connection_id
    // and therefore a different key. The old `same_channel` guard (which was
    // needed when keys were session-keyed and last-attach-wins could overwrite) is
    // no longer necessary for correctness, but we keep a remove_if for the view
    // state as an extra safety belt: if for any reason the entry was already
    // removed (e.g. by an explicit deregistration path in the future), the remove
    // is a harmless no-op.
    let ctrl_removed = control.remove(&connection_id);
    let vs_removed = view_state.remove(&connection_id);
    if ctrl_removed.is_some() || vs_removed.is_some() {
        log::debug!(
            "relay inbound [{session}] connection_id={connection_id}: teardown — \
             removed registry entries"
        );
    } else {
        log::debug!(
            "relay inbound [{session}] connection_id={connection_id}: teardown — \
             registry entries already absent (no-op)"
        );
    }
    // Attach eviction: release this relay's key only if it still holds it — an
    // evicted relay's successor keeps its slot (`AttachRegistry::deregister`).
    drop(attach_lease);
    // _guard drops here → reader thread shutdown.
}

// ─── WatchPanes exclusion ─────────────────────────────────────────────────────

/// Publish the pane this attach shows to the live-attach registry
/// ([`super::live_attaches`]): the sender's own answer when it knows it
/// ([`MuxSender::attached_pane`]), else the focused pane this relay tracks
/// (`None` after a bare tab or space switch). Followers are woken only on a
/// change; an attach that never registered is a no-op.
fn publish_attached_pane(
    sender: &dyn MuxSender,
    view_state: &ViewStateRegistry,
    connection_id: &str,
) {
    let pane = sender.attached_pane().or_else(|| {
        view_state
            .get(connection_id)
            .and_then(|entry| entry.state.focused_pane)
    });
    super::live_attaches().publish_pane(connection_id, pane);
}

// ─── Resize floor ───────────────────────────────────────────────────────────

/// Floor a live `Resize` frame's rows/cols the same way attach-time geometry
/// is floored ([`super::clamp_dim`], rows to [`super::MIN_TERMINAL_ROWS`],
/// cols to [`super::MIN_TERMINAL_COLS`]).
///
/// Pulled out of the `select!` arm so the live-resize path — repeatable at
/// will inside an open stream, unlike the one-shot attach path — has its own
/// direct test coverage rather than relying on "it calls the same helper" by
/// inspection alone.
fn floored_resize(r: &crate::proto::Resize) -> (u16, u16) {
    let rows = super::clamp_dim(r.rows, 24, super::MIN_TERMINAL_ROWS);
    let cols = super::clamp_dim(r.cols, 80, super::MIN_TERMINAL_COLS);
    (rows, cols)
}

// ─── Read-only boundary (routed controls) ────────────────────────────────────

/// The control half of the read-only boundary, stated once and exhaustively.
///
/// A read-only token may change what THIS connection looks at: which tab it
/// renders ([`RelayControl::SwitchTab`]), which pane holds its focus
/// ([`RelayControl::FocusPane`]), which space its stream is pointed at
/// ([`RelayControl::SwitchSpace`]) — none of which moves any other client — and
/// it may read ([`RelayControl::QueryLayout`]). It may not change the layout
/// every client on the tab shares, which is why [`RelayControl::ToggleFullscreen`]
/// and the three creates ([`RelayControl::NewPane`], [`RelayControl::NewTab`],
/// [`RelayControl::CreateSpace`]) are the routed controls it never gets to apply.
///
/// Returns the control's name when a read-only token must NOT apply it (the name
/// goes in the drop log), or `None` when it may. The match is exhaustive on
/// purpose: a new control variant has to state which side of the boundary it
/// falls on before it compiles.
///
/// A *denied* control that carried a reply channel has that channel dropped by
/// [`gate_control`], which the waiting RPC sees as a cancelled receiver rather
/// than an error. Every denied control's RPC handler (`grpc/pane_ops.rs`,
/// `grpc/tab_ops.rs`, `grpc/space_ops.rs`) reads a cancelled receiver as
/// "nothing was applied" — answering `ok:false`, or for a create on a
/// non-collapsed (zellij) session taking the ephemeral backend path it would
/// have taken anyway — and in practice a read-only caller is rejected at the
/// RPC gate before routing. A future denied
/// variant whose caller cannot treat a cancelled receiver that way must be
/// refused in its own arm, with an explicit reply, instead of here.
fn read_only_denies(cmd: &RelayControl) -> Option<&'static str> {
    match cmd {
        RelayControl::SwitchTab(_)
        | RelayControl::FocusPane(_)
        | RelayControl::SwitchSpace { .. }
        | RelayControl::QueryLayout { .. } => None,
        RelayControl::ToggleFullscreen { .. } => Some("ToggleFullscreen"),
        // Creating a pane, tab or space adds structure every client sees. Their
        // RPCs reject a read-only token before routing, and read a dropped reply
        // as "nothing was created" (`ok:false`), so the drop here is safe.
        RelayControl::NewPane { .. } => Some("NewPane"),
        RelayControl::NewTab { .. } => Some("NewTab"),
        RelayControl::CreateSpace { .. } => Some("CreateSpace"),
    }
}

// ─── Relay teardown signal ──────────────────────────────────────────────────

/// Raises the backend's [`MuxSender::relay_teardown_flag`] when dropped — that
/// is, when the inbound loop ends on any path. Declared after the
/// [`ShutdownGuard`] binding so it drops before it.
struct RelayTeardown(Option<Arc<std::sync::atomic::AtomicBool>>);

impl Drop for RelayTeardown {
    fn drop(&mut self) {
        if let Some(flag) = &self.0 {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

// ─── Relay-routed creates ───────────────────────────────────────────────────

/// The reply for a create op that panicked on the blocking pool: it may have
/// created the object before it died, so the outcome is unknown.
fn op_died(op: &'static str) -> anyhow::Error {
    anyhow::Error::new(CreateOutcomeUnknown {
        op,
        cause: "the op panicked mid-flight; stream torn down".to_owned(),
    })
}

/// Record where a successful create left this connection, log the outcome, and
/// fulfil the RPC's reply.
///
/// When the connection followed the create ([`CreateOutcome::Attached`]) it now
/// renders the new pane, in its tab and space, so all three are recorded (keyed
/// by `connection_id`, so a co-attached relay's slot is never touched). A create
/// it could not follow records nothing: the re-point failure is ending this
/// stream. A [`CreateUnsupported`] answer is not a failure — a backstop the RPC
/// treats as "take the ephemeral backend path" — so it is logged at `debug!`.
fn finish_create(
    op: &str,
    result: anyhow::Result<CreateOutcome>,
    reply: CreateReply,
    view_state: &ViewStateRegistry,
    connection_id: &str,
    session: &str,
) {
    match &result {
        Ok(CreateOutcome::Attached(view)) => {
            log::info!(
                "relay inbound [{session}]: {op} landed — now on pane {} (tab {}, space '{}')",
                view.pane.id,
                view.tab_id,
                view.space_id
            );
            if let Some(mut entry) = view_state.get_mut(connection_id) {
                record_created_view(&mut entry.state, view);
            }
        }
        Ok(CreateOutcome::CreatedNotAttached { view, cause }) => {
            log::warn!(
                "relay inbound [{session}]: {op} created pane {} (tab {}, space '{}') but this \
                 connection could not follow it: {cause}",
                view.pane.id,
                view.tab_id,
                view.space_id
            );
        }
        Err(e) if CreateUnsupported::is(e) => {
            log::debug!("relay inbound [{session}]: {op} unsupported by this sender: {e}");
        }
        Err(e) => log::warn!("relay inbound [{session}]: {op} failed: {e:#}"),
    }
    // The receiver may be gone (the RPC timed out) — harmless.
    let _ = reply.send(result);
}

/// Apply a landed create to this relay's view state: the connection's stream is
/// now attached to the new pane, so it is the tracked focus, its tab the tracked
/// tab (both known from the create's own answer, so they agree), and its space
/// the connection's current one.
fn record_created_view(state: &mut RelayViewState, view: &CreatedView) {
    state.focused_pane = Some(view.pane);
    state.active_tab = Some(view.tab_id);
    state.current_space = Some(view.space_id.clone());
}

/// Apply [`read_only_denies`] to one routed command before the inbound loop acts
/// on it: `None` — nothing to do this iteration — for a command a read-only token
/// may not apply, the command itself otherwise.
///
/// This is the ONLY read-only check on the control path; the `select!` arms below
/// it are tier-blind.
///
/// `credential_read_only` is the CREDENTIAL's status, never the view-only widening:
/// a view-only attach restricts its own client stream only, and a routed command
/// carries the rights of the credential that issued the unary RPC.
fn gate_control(
    cmd: Option<RelayControl>,
    credential_read_only: bool,
    session: &str,
) -> Option<RelayControl> {
    let cmd = cmd?;
    if credential_read_only && let Some(denied) = read_only_denies(&cmd) {
        log::trace!("relay inbound [{session}]: dropping {denied} (read-only token)");
        return None;
    }
    Some(cmd)
}

// ─── Fullscreen toggle ───────────────────────────────────────────────────────

/// `"pane 27"` / `"plugin pane 3"` — the target as named in a refusal message.
fn pane_label(pane: PaneRef) -> String {
    if pane.is_plugin {
        format!("plugin pane {}", pane.id)
    } else {
        format!("pane {}", pane.id)
    }
}

/// The refusal for a hidden floating target. Acting on one is what dropped the
/// relay on the device gate: making it fill needs the floating layer shown,
/// and zellij answers the relay's own `ShowFloatingPanes` with `Exit`.
fn hidden_floating_refusal(pane: PaneRef) -> String {
    format!(
        "{} is a hidden floating pane; fullscreen applies to tiled panes",
        pane_label(pane)
    )
}

/// The refusal for an exit or floating hide aimed at a pane whose tab is not
/// the relay's own: both act on the relay client's ACTIVE tab, so applying
/// them would act on a different pane than the one named.
fn other_tab_refusal(pane: PaneRef) -> String {
    format!("{} is in another tab; switch to it first", pane_label(pane))
}

/// The refusal for an exit or floating hide when the backend reports tab ids
/// but the relay cannot place ITS OWN tab (no tracked focus it can locate, no
/// tracked tab from its own last move). Fail closed: the union `active` flag
/// is not evidence of which tab this client is on.
const RELAY_TAB_UNKNOWN: &str = "relay tab unknown; switch to the pane's tab first";
/// Refusal for an exit while the relay tracks no focused pane: the exit
/// sequence refocuses the relay's own fullscreen pane, and the caller's target
/// is not a safe stand-in (see `resolve_live_context`).
const RELAY_FOCUS_UNKNOWN: &str = "relay focus unknown; tap the fullscreen pane first";

/// What this relay knows of its OWN view, copied out of its `ViewStateEntry`
/// (B-FOCUS) for the fullscreen resolution.
///
/// **Tracking rule: a tracked tab is evidence only after this connection's
/// own move landed.** Every applied action that moves the relay records its
/// destination — SwitchTab its tab; FocusPane its pane, with the tab marked
/// unknown (the arm does no layout read; the next resolution locates the pane);
/// an enter / fill toggle the target and the target's tab; a floating hide
/// the tab it was verified on, with the focus cleared (focus went to an
/// untracked tiled pane); SwitchSpace clears both. So whenever `focused_pane`
/// and `active_tab` are both set they agree, and an `active_tab` never
/// outlives the move that set it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RelayTabView {
    /// The pane this relay last focused (FocusPane / fill / enter toggle).
    focused_pane: Option<PaneRef>,
    /// The tab this relay's own last move landed on (attach resume seed,
    /// SwitchTab, enter / fill / hide toggle); `None` when unknown.
    active_tab: Option<u64>,
}

impl RelayTabView {
    fn of(state: &RelayViewState) -> Self {
        RelayTabView {
            focused_pane: state.focused_pane,
            active_tab: state.active_tab,
        }
    }
}

/// The tab THIS relay client is on, from its own evidence only, or `None`
/// when it cannot say.
///
/// A tracked focused pane decides when there is one: the live read located it
/// (`relay_focus_tab_id`), which reflects a cross-tab FocusPane. If that pane
/// no longer exists the answer is `None`, NOT the older tracked tab — closing
/// the last pane of a tab moves the client to another tab, so the tab recorded
/// before the close is no longer evidence. With no tracked focus, the tab this
/// connection's own last move landed on decides. zellij's per-tab `active`
/// flag (a union over clients) is never consulted.
fn relay_own_tab(ctx: &PaneFullscreenContext, view: RelayTabView) -> Option<u64> {
    if view.focused_pane.is_some() {
        ctx.relay_focus_tab_id
    } else {
        view.active_tab
    }
}

/// Gate for the two sequences that act on the relay client's ACTIVE tab
/// rather than on the named pane — the tiled exit (`ToggleFocusNoUiFullscreen`
/// on an already-fullscreen tab) and the floating hide (`ToggleFloatingPanes`;
/// zellij `screen.rs` `active_tab_and_connected_client_id`): the target's tab
/// must be the relay's own.
///
/// - The backend reports no tab ids (`ctx.tab_id == None`, herdr): permissive,
///   exactly the prior behaviour.
/// - The relay's own tab is the target's: allowed.
/// - It is another tab: refused, "pane N is in another tab; switch to it first".
/// - The relay cannot place its own tab: refused, [`RELAY_TAB_UNKNOWN`].
fn require_relay_tab(
    pane: PaneRef,
    ctx: &PaneFullscreenContext,
    view: RelayTabView,
) -> Result<(), String> {
    let Some(target_tab) = ctx.tab_id else {
        return Ok(());
    };
    match relay_own_tab(ctx, view) {
        Some(relay_tab) if relay_tab == target_tab => Ok(()),
        Some(_) => Err(other_tab_refusal(pane)),
        None => Err(RELAY_TAB_UNKNOWN.to_owned()),
    }
}

/// Whether the target is already this relay's tracked focused pane (the
/// zellij fill sequence then skips its focus move; the tiled sequences always
/// refocus). A TILED target does not count while its tab's floating layer is
/// visible — zellij then keeps the client's active pane on the floating layer.
fn target_is_relay_focus(
    pane: PaneRef,
    is_floating: bool,
    floating_visible: bool,
    view: RelayTabView,
) -> bool {
    view.focused_pane == Some(pane) && (is_floating || !floating_visible)
}

/// Where an applied toggle leaves this relay's tracked tab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TabAfter {
    /// The relay is on this tab once the sequence has landed: the target's tab
    /// for an enter / fill (its focus move switched there), or the tab an exit
    /// / hide was verified on (neither moves the client).
    Known(u64),
    /// A focus move was sent to a pane whose tab the relay cannot name (a
    /// client-hinted enter / fill): the tracked tab is no longer evidence.
    Unknown,
    /// No move was sent and the backend reports no tab ids: keep what the
    /// relay tracked.
    Unchanged,
}

/// An applied toggle: the hint the sender was given, and where it leaves the
/// relay's tracked tab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AppliedToggle {
    hint: FullscreenHint,
    tab_after: TabAfter,
    /// The pane the sender is given: the caller's target, except on the exit
    /// path, where it is the relay's tracked focused pane (the fullscreen pane)
    /// so the refocus that precedes the toggle never lands on a hidden pane and
    /// moves the fullscreen there. Only a backend without tab ids exits on the
    /// caller's target.
    pane: PaneRef,
}

/// Resolve a LIVE backend context into the toggle to apply, or a refusal.
///
/// Final decision table (no action is sent on a refusal):
///
/// | target                                   | relay tab gate | outcome / sequence |
/// |------------------------------------------|----------------|--------------------|
/// | not reported by the backend              | —              | refused "pane N not found" |
/// | floating, layer hidden                   | —              | refused (hidden floating) |
/// | floating, visible, the focused floating  | required       | HIDE: `ToggleFloatingPanes` |
/// | floating, visible, not focused           | none           | FILL: [focus] + coordinates |
/// | tiled, tab already fullscreen            | required       | EXIT: focus(relay's own pane) + toggle |
/// | tiled, tab not fullscreen                | none           | ENTER: focus(target) + toggle |
///
/// "Required" is [`require_relay_tab`]. `[focus]` is `FocusPaneByPaneId`, which
/// switches tabs itself; the fill path skips it when [`target_is_relay_focus`]
/// holds, the tiled paths never do (the toggle needs this client's active-pane
/// entry). The exit's focus lands on the relay's tracked focused pane, never
/// the caller's target; without one the exit is refused (tab-aware backends).
fn resolve_live_context(
    pane: PaneRef,
    ctx: PaneFullscreenContext,
    view: RelayTabView,
) -> Result<AppliedToggle, String> {
    if !ctx.exists {
        return Err(format!("{} not found", pane_label(pane)));
    }
    if ctx.is_floating && !ctx.floating_visible {
        return Err(hidden_floating_refusal(pane));
    }
    let is_focused_floating = ctx.is_floating && ctx.focused_floating == Some(pane);
    let hide = is_focused_floating;
    let exit = !ctx.is_floating && ctx.tab_fullscreen;
    if hide || exit {
        require_relay_tab(pane, &ctx, view)?;
    }
    // The exit sequence refocuses the relay's OWN fullscreen pane before the
    // toggle (a bare toggle is a no-op for a client without an active-pane
    // entry). `require_relay_tab` has just placed the tracked focus on the
    // target's tab, so it is the fullscreen pane. Without a tracked focus the
    // exit is refused rather than anchored on the caller's target: zellij flags
    // `is_fullscreen` as a union over clients, so the target may be a HIDDEN
    // pane, and refocusing one unsets fullscreen before the toggle re-enters it
    // there (the device-gate-2 symptom). A backend without tab ids (herdr) has
    // no per-client active pane to miss and stays permissive on the target.
    let send_pane = match (exit, view.focused_pane, ctx.tab_id) {
        (true, Some(anchor), _) => anchor,
        (true, None, Some(_)) => return Err(RELAY_FOCUS_UNKNOWN.to_owned()),
        _ => pane,
    };
    let hint = FullscreenHint {
        is_floating: ctx.is_floating,
        floating_visible: ctx.floating_visible,
        is_focused_floating,
        tab_fullscreen: ctx.tab_fullscreen,
        target_is_relay_focus: target_is_relay_focus(
            pane,
            ctx.is_floating,
            ctx.floating_visible,
            view,
        ),
    };
    let tab_after = match ctx.tab_id {
        Some(tab) => TabAfter::Known(tab),
        None => TabAfter::Unchanged,
    };
    Ok(AppliedToggle {
        hint,
        tab_after,
        pane: send_pane,
    })
}

/// Whether a client hint resolves to the floating HIDE path. A hint cannot
/// place the target's tab, so such a hint is not trusted: the hide acts on the
/// relay's active tab, and only the live read can gate it.
fn hint_is_hide(hint: FloatingHint) -> bool {
    hint.target_is_floating && hint.floating_visible && hint.target_is_focused_floating
}

/// Resolve a CLIENT-SUPPLIED hint (Bug 2c) into the toggle to apply, or a
/// refusal. A hint cannot say whether the pane exists, whether its tab is
/// already fullscreen or which tab holds it, so `tab_fullscreen` stays `false`
/// (the enter sequence), a hide is never resolved here ([`hint_is_hide`]), and
/// a focus move leaves the relay's tab unknown; a hint that attests a hidden
/// floating target is refused like a live one.
fn resolve_client_hint(
    pane: PaneRef,
    hint: FloatingHint,
    view: RelayTabView,
) -> Result<AppliedToggle, String> {
    if hint.target_is_floating && !hint.floating_visible {
        return Err(hidden_floating_refusal(pane));
    }
    let skip_focus =
        target_is_relay_focus(pane, hint.target_is_floating, hint.floating_visible, view);
    Ok(AppliedToggle {
        hint: FullscreenHint {
            is_floating: hint.target_is_floating,
            floating_visible: hint.floating_visible,
            is_focused_floating: hint.target_is_focused_floating,
            tab_fullscreen: false,
            target_is_relay_focus: skip_focus,
        },
        tab_after: if skip_focus {
            TabAfter::Unchanged
        } else {
            TabAfter::Unknown
        },
        pane,
    })
}

/// Resolve the toggle target: the client hint when one is attested (and does
/// not resolve to a hide), otherwise a live
/// [`MuxBackend::pane_fullscreen_context`] query.
///
/// Bug 2c: prefer the CLIENT HINT — it skips a synchronous IPC query on the
/// select-loop hot path. FALLBACK (no hint, or a hinted hide): the live query,
/// so out-of-band state is reflected immediately (M4). HANG FIX (BE-HANG)
/// preserved: the blocking query runs in `spawn_blocking` under
/// [`FLOAT_QUERY_TIMEOUT`], so a stalled socket can never wedge the loop. A
/// query that times out or fails sends nothing and answers an error — it no
/// longer degrades to the tiled sequence, which could move the fullscreen onto
/// the wrong pane. The caller gets a generic message; the cause goes to the
/// log.
async fn resolve_toggle_target(
    backend: &Arc<dyn MuxBackend>,
    session: &str,
    pane: PaneRef,
    hint: Option<FloatingHint>,
    view: RelayTabView,
) -> Result<AppliedToggle, String> {
    match hint {
        Some(h) if !hint_is_hide(h) => return resolve_client_hint(pane, h, view),
        Some(_) => log::debug!(
            "relay inbound [{session}]: hinted hide for {pane:?} re-resolved live \
             (a hint cannot place the target's tab)"
        ),
        None => {}
    }
    let query_backend = backend.clone();
    let s = session.to_owned();
    let relay_focus = view.focused_pane;
    let query_fut = tokio::task::spawn_blocking(move || {
        query_backend.pane_fullscreen_context(&s, pane, relay_focus)
    });
    match tokio::time::timeout(FLOAT_QUERY_TIMEOUT, query_fut).await {
        Ok(Ok(Ok(ctx))) => {
            let resolved = resolve_live_context(pane, ctx, view);
            if resolved.is_err() {
                log::debug!(
                    "relay inbound [{session}]: live context for {pane:?}: {ctx:?} \
                     (relay view {view:?}; `tab_active` is diagnostic only)"
                );
            }
            resolved
        }
        Ok(Ok(Err(e))) => {
            log::warn!(
                "relay inbound [{session}]: live pane query for {pane:?} failed — \
                 skipping ToggleFullscreen: {e:#}"
            );
            Err(format!(
                "could not read the live state of {}; fullscreen skipped",
                pane_label(pane)
            ))
        }
        Ok(Err(join_err)) => {
            log::warn!(
                "relay inbound [{session}]: live pane query for {pane:?} panicked — \
                 skipping ToggleFullscreen: {join_err}"
            );
            Err(format!(
                "could not read the live state of {}; fullscreen skipped",
                pane_label(pane)
            ))
        }
        Err(_elapsed) => {
            log::warn!(
                "relay inbound [{session}]: live pane query timed out after \
                 {FLOAT_QUERY_TIMEOUT:?} — skipping ToggleFullscreen to avoid wedging the loop"
            );
            // Degrade: skip the toggle rather than hang. The user can retry;
            // the session is not frozen.
            Err(format!(
                "live state of {} timed out; fullscreen skipped",
                pane_label(pane)
            ))
        }
    }
}

/// Whether the RPC waiting on `reply` has already given up — its receiver was
/// dropped (the handler's reply timeout fired, or the caller went away). A
/// caller that does not wait (`None`) never gives up.
fn rpc_gave_up(reply: Option<&ToggleFullscreenReply>) -> bool {
    reply.is_some_and(|r| r.is_closed())
}

/// The (unread) answer for a toggle whose RPC already gave up.
fn abandoned_message(pane: PaneRef) -> String {
    format!(
        "fullscreen toggle for {} abandoned by its caller; nothing sent",
        pane_label(pane)
    )
}

/// One fullscreen toggle: resolve the target, then — unless it was refused —
/// send the backend's action sequence through `sender`. Returns the applied
/// toggle (the caller derives its view-state update from it) or the message
/// the RPC answers `ok:false` with. A refusal sends nothing.
///
/// `reply` is only inspected, never consumed: when its receiver is already
/// closed — before the resolution or after it, since the live read can take
/// most of the RPC's reply budget — the RPC has answered `ok:false` already,
/// so the toggle is skipped with nothing sent (a late toggle that applies
/// anyway is reversed by the user's retry).
async fn toggle_fullscreen_once(
    sender: &mut dyn MuxSender,
    backend: &Arc<dyn MuxBackend>,
    session: &str,
    pane: PaneRef,
    hint: Option<FloatingHint>,
    view: RelayTabView,
    reply: Option<&ToggleFullscreenReply>,
) -> Result<AppliedToggle, String> {
    if rpc_gave_up(reply) {
        log::info!(
            "relay inbound [{session}]: ToggleFullscreen for {pane:?} skipped before \
             resolving: its RPC already gave up"
        );
        return Err(abandoned_message(pane));
    }
    let resolved = match resolve_toggle_target(backend, session, pane, hint, view).await {
        Ok(resolved) => resolved,
        Err(refusal) => {
            log::info!("relay inbound [{session}]: ToggleFullscreen refused: {refusal}");
            return Err(refusal);
        }
    };
    if rpc_gave_up(reply) {
        log::info!(
            "relay inbound [{session}]: ToggleFullscreen for {pane:?} skipped before \
             sending: its RPC already gave up"
        );
        return Err(abandoned_message(pane));
    }
    log::info!(
        "relay inbound [{session}]: ToggleFullscreen {pane:?} resolved: send={:?} hint={:?} \
         view={view:?}",
        resolved.pane,
        resolved.hint
    );
    // The hide / fill / exit / enter action sequence is backend-specific and
    // lives behind `toggle_fullscreen` (the zellij impl in `multiplexer::zellij`).
    if let Err(e) = sender.toggle_fullscreen(resolved.pane, resolved.hint) {
        log::warn!("relay inbound [{session}]: ToggleFullscreen failed: {e:#}");
        return Err(format!(
            "fullscreen toggle for {} could not be sent",
            pane_label(pane)
        ));
    }
    Ok(resolved)
}

/// What an applied toggle does to this relay's tracked focused pane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToggleFocusEffect {
    /// Hide path: focus went back to an untracked tiled pane.
    Cleared,
    /// Exit path: no focus move was sent.
    Unchanged,
    /// Fill / enter path: the relay client now focuses the target.
    Focused,
}

/// Map an applied hint to its [`ToggleFocusEffect`] — the same decision the
/// zellij sender makes when it picks the action sequence.
fn toggle_focus_effect(applied: &FullscreenHint) -> ToggleFocusEffect {
    if applied.is_floating {
        if applied.floating_visible && applied.is_focused_floating {
            ToggleFocusEffect::Cleared
        } else {
            ToggleFocusEffect::Focused
        }
    } else if applied.tab_fullscreen {
        ToggleFocusEffect::Unchanged
    } else {
        ToggleFocusEffect::Focused
    }
}

/// Record an applied toggle in this relay's view state: the focus effect of
/// its sequence, and the tab it leaves the relay on (see [`RelayTabView`] for
/// the tracking rule).
fn record_applied_toggle(state: &mut RelayViewState, pane: PaneRef, applied: &AppliedToggle) {
    match toggle_focus_effect(&applied.hint) {
        ToggleFocusEffect::Cleared => state.focused_pane = None,
        ToggleFocusEffect::Unchanged => {}
        ToggleFocusEffect::Focused => state.focused_pane = Some(pane),
    }
    match applied.tab_after {
        TabAfter::Known(tab) => state.active_tab = Some(tab),
        TabAfter::Unknown => state.active_tab = None,
        TabAfter::Unchanged => {}
    }
}

// ─── Token re-validation ──────────────────────────────────────────────────────

/// Re-validate the attach's bearer token (Major H).  Runs the blocking SQLite
/// check on the blocking pool.  Returns `true` only if the token is still
/// present and unexpired; `false` (revoke the stream) on absence, invalidity,
/// or any error — fail closed.
async fn revalidate_token(token: Option<&str>, session: &str) -> bool {
    let Some(token) = token else {
        log::warn!("relay inbound [{session}]: no token to re-validate → failing closed");
        return false;
    };
    let token = token.to_owned();
    match tokio::task::spawn_blocking(move || crate::ipc::validate_session_token(&token)).await {
        Ok(Ok(valid)) => valid,
        Ok(Err(e)) => {
            log::warn!("relay [{session}]: token re-validation DB error (failing closed): {e}");
            false
        }
        Err(e) => {
            log::warn!(
                "relay [{session}]: token re-validation task panicked (failing closed): {e}"
            );
            false
        }
    }
}

// ─── Blocking sender control ops ─────────────────────────────────────────────

/// Run one blocking [`MuxSender`] control op on the blocking pool, moving the
/// boxed sender in and out (the `MuxSender` contract: methods are blocking and
/// "callers … run these on `spawn_blocking`"). On herdr a tab/pane/space switch
/// performs a JSON-API resolution plus a full release-then-reconnect wire
/// handshake — up to several `WIRE_TIMEOUT`-bounded steps that must not stall
/// the inbound `select!` loop. No outer timeout: every step inside the op is
/// individually bounded (control per-call timeout, wire read/write timeouts),
/// and abandoning the task on a timeout would lose the sender anyway.
///
/// Returns `(None, Err(..))` when the op **panicked** (`JoinError`) — the
/// sender is gone and the caller must tear the stream down (the client-side
/// auto-reattach flow recovers).
async fn run_sender_op<T, F>(
    sender: Box<dyn MuxSender>,
    op: F,
) -> (Option<Box<dyn MuxSender>>, anyhow::Result<T>)
where
    T: Send + 'static,
    F: FnOnce(&mut dyn MuxSender) -> anyhow::Result<T> + Send + 'static,
{
    match tokio::task::spawn_blocking(move || {
        let mut s = sender;
        let r = op(&mut *s);
        (s, r)
    })
    .await
    {
        Ok((s, r)) => (Some(s), r),
        Err(join_err) => (
            None,
            Err(anyhow::anyhow!("sender control op panicked: {join_err}")),
        ),
    }
}

// ─── Input forwarding ────────────────────────────────────────────────────────

/// Handle one inbound `Input` frame:
///
/// 1. **Read-only gate** — input is session content: these bytes are typed
///    straight into the focused pane's application, so a read-only token never
///    gets to send one. It is the frame half of the same boundary
///    [`read_only_denies`] draws for routed controls, and it does not move with
///    them: a viewer that may now change tab, pane, space, size and scroll still
///    may not type.
/// 2. **Size cap** — a per-frame bound matching the `WriteToPane` cap, so a
///    single frame can't push an unbounded write into the session IPC channel.
/// 3. Forward via [`forward_input`].
fn handle_input_frame(sender: &mut dyn MuxSender, bytes: Vec<u8>, read_only: bool, session: &str) {
    if read_only {
        log::trace!("relay inbound [{session}]: dropping input frame (read-only token)");
        return;
    }
    if bytes.len() > MAX_INPUT_FRAME_BYTES {
        log::warn!(
            "relay inbound [{session}]: dropping oversized input frame \
             ({} bytes > {MAX_INPUT_FRAME_BYTES} byte limit)",
            bytes.len()
        );
        return;
    }
    if let Err(e) = forward_input(sender, bytes) {
        log::warn!("relay inbound [{session}]: input send failed: {e:#}");
    }
}

/// Forward raw input bytes to the focused pane.
///
/// UTF-8 text goes via `send_input_chars` (the A2-proven `WriteChars` path);
/// non-UTF-8 byte sequences (e.g. raw ESC) go via `send_input_bytes` (`Write`).
fn forward_input(sender: &mut dyn MuxSender, bytes: Vec<u8>) -> anyhow::Result<()> {
    match String::from_utf8(bytes) {
        Ok(text) => sender.send_input_chars(&text),
        Err(e) => sender.send_input_bytes(e.into_bytes()),
    }
}

// ─── Layout-query dispatch (P2.00 A-1) ─────────────────────────────────────────

/// Dispatch a relay-routed `QueryLayout`. **Never awaits and never blocks the
/// inbound task** — runs inline on the inbound `select!` arm and returns
/// immediately, so it can never wedge input forwarding or the bearer recheck.
///
/// Two paths, chosen by the backend's [`MuxSender::has_sync_layout`] predicate
/// (B1 — the predicate is cheap and side-effect-free; we can't "peek" by calling
/// `query_layout_result`, since that call performs the blocking query):
///
/// 1. **Out-of-band fast-path** (`has_sync_layout() == true`, herdr) — the backend
///    answers layout over a separate control socket via
///    [`MuxSender::query_layout_result`]. That is blocking local-socket I/O
///    (`2 + N_tabs` round-trips), so we do NOT run it inline: we `box_clone` the
///    sender and run `query_layout_result` on the **blocking pool**
///    (`spawn_blocking`), fulfilling `reply` from there. We do NOT arm an in-flight
///    query nor fire any wire actions, and the arm returns immediately — the
///    inbound select loop never stalls on the query. The existing
///    `RELAY_QUERY_TIMEOUT` in `grpc.rs` bounds the `reply` wait (herdr completes
///    in ms, so it is never hit).
///
/// 2. **In-band path** (`has_sync_layout() == false`, zellij — the default) — the
///    existing zellij flow, byte-identical: hand an [`InFlightQuery`] to the render
///    thread BEFORE firing the actions (so the first `Log` can't arrive before the
///    slot is armed), then fire ListTabs THEN ListPanes over the neutral sender and
///    return. The render thread (sole owner of `recv()`) pairs the two `Log`
///    replies and fulfills `reply`; the single timeout bound stays
///    `RELAY_QUERY_TIMEOUT` in `grpc.rs`.
fn handle_query_layout(
    sender: &mut dyn MuxSender,
    query_tx: &QueryTx,
    reply: QueryReply,
    seq: u64,
    session: &str,
) {
    // B1: out-of-band fast-path. A sync-layout backend (herdr) answers layout via
    // blocking local-socket I/O — keep it OFF the inbound task by running it on the
    // blocking pool. We branch on the cheap predicate (not on the query result)
    // because `query_layout_result` *does* the blocking work.
    if sender.has_sync_layout() {
        log::debug!(
            "relay inbound [{session}]: QueryLayout seq={seq} → sync-layout backend; \
             dispatching query_layout_result on the blocking pool (no in-flight arm)"
        );
        // `box_clone` only needs `&self`; the clone is `Send + 'static`, so it (and
        // the `reply` oneshot) move into the spawn_blocking closure. The query only
        // touches the cloned control Arc; for herdr the dup'd wire fd is unused.
        let mut q = sender.box_clone();
        tokio::task::spawn_blocking(move || {
            let res = q.query_layout_result().unwrap_or_else(|| {
                Err(anyhow::anyhow!(
                    "query_layout_result returned None for a sync-layout backend"
                ))
            });
            // Receiver may already be gone (grpc RELAY_QUERY_TIMEOUT dropped it) —
            // a closed-channel send is a harmless no-op.
            let _ = reply.send(res);
        });
        return;
    }

    log::debug!("relay inbound [{session}]: QueryLayout seq={seq} requested (in-band path)");

    // In-band (zellij) path — unchanged. Hand the query to the render thread
    // BEFORE sending the actions, so the first Log can't arrive before the render
    // thread has the slot armed. (Even if it momentarily does, the post-recv
    // drain in render_loop picks it up; arming first is the simpler ordering.)
    let in_flight = InFlightQuery {
        seq,
        reply,
        tabs: None,
    };
    if let Err(returned) = query_tx.send(in_flight) {
        // Render thread is gone; reply via the sender we get back so grpc falls
        // back to the ephemeral path.
        log::warn!(
            "relay inbound [{session}]: QueryLayout seq={seq}: render thread \
             gone (query_tx send failed)"
        );
        let _ = returned
            .0
            .reply
            .send(Err(anyhow::anyhow!("render thread not available")));
        return;
    }

    // Fire the layout query (ListTabs THEN ListPanes) over the neutral sender.
    // The InFlightQuery is already owned by the render thread; if a send fails to
    // produce a Log, its reply cancels via RELAY_QUERY_TIMEOUT / close detection.
    // We just log — we can't reach `reply` from here anymore.
    if let Err(e) = sender.query_layout() {
        log::warn!(
            "relay inbound [{session}]: QueryLayout seq={seq}: query_layout send \
             failed (render thread will retire the query): {e:#}"
        );
        return;
    }
    log::trace!(
        "relay inbound [{session}]: QueryLayout seq={seq} dispatched \
         (render thread will fulfill)"
    );
}

// ─── Mouse forwarding ────────────────────────────────────────────────────────

/// Handle one inbound [`MouseInput`] frame:
///
/// 1. **Read-only gate, by mouse class** — a wheel event scrolls what this viewer
///    is looking at, so a read-only token may send one. Every other class — a
///    click, press, release or drag — is delivered into the pane's application
///    exactly like a keystroke, so a read-only token may not, and the gate is an
///    allow-list ([`is_wheel_kind`]) rather than a deny-list: an unrecognised
///    kind, which is how a class this build does not know arrives on the wire,
///    fails closed.
/// 2. **Viewport bound check** — coordinates must lie inside THIS relay's own
///    grid (attach size, updated by Resize frames); anything outside is a
///    client bug or abuse and is dropped with a warning.
/// 3. Forward via [`MuxSender::send_mouse`]. As-self routing resolves the target
///    pane from THIS connection's own focus, but the resulting scroll lands on
///    that pane's SHARED viewport — every client watching the same pane sees it,
///    so it is NOT scoped to this connection. Measured, not inferred; see
///    `ZellijBackend::send_mouse` for the experiment.
fn handle_mouse_frame(
    sender: &mut dyn MuxSender,
    m: &MouseInput,
    read_only: bool,
    grid_rows: u16,
    grid_cols: u16,
    session: &str,
) {
    if read_only && !is_wheel_kind(m.kind) {
        log::trace!(
            "relay inbound [{session}]: dropping non-wheel mouse frame \
             (kind={}, read-only token)",
            m.kind
        );
        return;
    }
    if m.col >= u32::from(grid_cols) || m.row >= u32::from(grid_rows) {
        log::warn!(
            "relay inbound [{session}]: dropping out-of-grid mouse frame \
             (col={}, row={}) for {grid_rows}x{grid_cols} grid",
            m.col,
            m.row,
        );
        return;
    }
    let kind = match m.kind() {
        MouseKind::WheelUp => MuxMouseKind::WheelUp,
        MouseKind::WheelDown => MuxMouseKind::WheelDown,
    };
    if let Err(e) = sender.send_mouse(kind, m.col as u16, m.row as u16) {
        log::warn!("relay inbound [{session}]: mouse send failed: {e:#}");
    }
}

/// Whether `raw` — the wire value of [`MouseInput::kind`] — is a wheel-class
/// [`MouseKind`], the one mouse class a read-only viewer may inject.
///
/// Deliberately reads the RAW field instead of the generated `kind()` accessor:
/// that accessor maps an unrecognised value onto the default variant (wheel-up),
/// which is exactly how a click-class kind from a newer client would smuggle
/// itself past an allow-list built on it. Comparing the raw value fails closed
/// on anything this build does not recognise.
///
/// A wheel class added to the enum later (a horizontal wheel, say) is denied to
/// read-only tokens until it is named here — the safe direction, and the reason
/// this is not written as "everything except the click classes".
fn is_wheel_kind(raw: i32) -> bool {
    raw == MouseKind::WheelUp as i32 || raw == MouseKind::WheelDown as i32
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::multiplexer::{FullscreenHint, LayoutSnapshot, MuxMouseKind, PaneRef, TabSnapshot};
    use std::sync::{Arc, Mutex};

    /// A configurable [`MuxSender`] fake for the `QueryLayout` dispatch tests.
    ///
    /// `has_sync` is the backend predicate the dispatch branches on; `sync` (taken
    /// once, shared across `box_clone`s) is what `query_layout_result` returns;
    /// `wire_fired` records whether the in-band `query_layout()` wire action was
    /// sent; `cloned` records whether `box_clone` was called (the sync path clones
    /// the sender to move it onto the blocking pool).
    struct FakeSender {
        has_sync: bool,
        sync: Arc<Mutex<Option<anyhow::Result<LayoutSnapshot>>>>,
        wire_fired: Arc<Mutex<bool>>,
        cloned: Arc<Mutex<bool>>,
        /// Every `send_mouse` call, recorded for the mouse-frame gate tests.
        mouse_events: Arc<Mutex<Vec<(MuxMouseKind, u16, u16)>>>,
        /// Every byte sequence that reached the session, recorded for the
        /// input-frame gate tests (both `send_input_*` paths land here).
        inputs: Arc<Mutex<Vec<Vec<u8>>>>,
        /// Every `go_to_tab` call, recorded for the `run_sender_op` tests.
        tab_switches: Arc<Mutex<Vec<u64>>>,
        /// When set, `go_to_tab` panics — exercises `run_sender_op`'s JoinError path.
        panic_on_tab: bool,
        /// Every `toggle_fullscreen` call with its resolved hint, recorded for
        /// the fullscreen resolution tests (empty ⇒ no action was sent).
        toggles: Arc<Mutex<Vec<(PaneRef, FullscreenHint)>>>,
        /// What the create methods answer: `Some(view)` creates (herdr-like),
        /// `None` answers `CreateUnsupported` like the trait default (zellij).
        created: Option<CreatedView>,
        /// Every create call that reached this sender.
        creates: Arc<Mutex<Vec<String>>>,
        /// What `relay_teardown_flag` hands the inbound loop (`None`: the trait
        /// default).
        teardown: Option<Arc<AtomicBool>>,
        /// When set, `toggle_fullscreen` and `go_to_tab` fail the way the real
        /// read-only tmux and rex senders do (nothing recorded as applied).
        refuse_controls: bool,
    }

    impl FakeSender {
        /// A minimal sender for tests that only care about `send_mouse` /
        /// `send_input_*`.
        fn plain() -> Self {
            FakeSender {
                has_sync: false,
                sync: Arc::new(Mutex::new(None)),
                wire_fired: Arc::new(Mutex::new(false)),
                cloned: Arc::new(Mutex::new(false)),
                mouse_events: Arc::new(Mutex::new(Vec::new())),
                inputs: Arc::new(Mutex::new(Vec::new())),
                tab_switches: Arc::new(Mutex::new(Vec::new())),
                panic_on_tab: false,
                toggles: Arc::new(Mutex::new(Vec::new())),
                created: None,
                creates: Arc::new(Mutex::new(Vec::new())),
                teardown: None,
                refuse_controls: false,
            }
        }

        /// Record one create and answer it as configured.
        fn create(&self, call: String, op: &'static str) -> anyhow::Result<CreateOutcome> {
            self.creates.lock().unwrap().push(call);
            self.created
                .clone()
                .map(CreateOutcome::Attached)
                .ok_or_else(|| anyhow::Error::new(CreateUnsupported { op }))
        }
    }

    impl MuxSender for FakeSender {
        fn has_sync_layout(&self) -> bool {
            self.has_sync
        }
        fn query_layout_result(&mut self) -> Option<anyhow::Result<LayoutSnapshot>> {
            self.sync.lock().unwrap().take()
        }
        fn query_layout(&mut self) -> anyhow::Result<()> {
            *self.wire_fired.lock().unwrap() = true;
            Ok(())
        }
        fn go_to_tab(&mut self, tab_id: u64) -> anyhow::Result<()> {
            if self.panic_on_tab {
                panic!("test: go_to_tab panicked");
            }
            if self.refuse_controls {
                anyhow::bail!("read-only attach: tab switch refused");
            }
            self.tab_switches.lock().unwrap().push(tab_id);
            Ok(())
        }
        fn focus_pane(&mut self, _pane: PaneRef) -> anyhow::Result<()> {
            Ok(())
        }
        fn toggle_fullscreen(&mut self, p: PaneRef, h: FullscreenHint) -> anyhow::Result<()> {
            if self.refuse_controls {
                anyhow::bail!("read-only attach: fullscreen refused");
            }
            self.toggles.lock().unwrap().push((p, h));
            Ok(())
        }
        fn send_input_chars(&mut self, text: &str) -> anyhow::Result<()> {
            self.inputs.lock().unwrap().push(text.as_bytes().to_vec());
            Ok(())
        }
        fn send_input_bytes(&mut self, bytes: Vec<u8>) -> anyhow::Result<()> {
            self.inputs.lock().unwrap().push(bytes);
            Ok(())
        }
        fn send_mouse(&mut self, kind: MuxMouseKind, col: u16, row: u16) -> anyhow::Result<()> {
            self.mouse_events.lock().unwrap().push((kind, col, row));
            Ok(())
        }
        fn send_resize(&mut self, _rows: u16, _cols: u16) -> anyhow::Result<()> {
            Ok(())
        }
        fn send_client_exited(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        fn new_pane(
            &mut self,
            floating: bool,
            name: Option<String>,
            direction: Option<crate::multiplexer::SplitDirection>,
        ) -> anyhow::Result<CreateOutcome> {
            let direction = direction.map_or(String::new(), |d| format!(" direction={d:?}"));
            self.create(
                format!("new_pane floating={floating} name={name:?}{direction}"),
                "NewPane",
            )
        }
        fn new_tab(&mut self, name: Option<String>) -> anyhow::Result<CreateOutcome> {
            self.create(format!("new_tab name={name:?}"), "NewTab")
        }
        fn create_space(&mut self, label: Option<String>) -> anyhow::Result<CreateOutcome> {
            self.create(format!("create_space label={label:?}"), "CreateSpace")
        }
        fn box_clone(&self) -> Box<dyn MuxSender> {
            // Sync-layout (herdr) path clones the sender to move it onto the
            // blocking pool; the clone shares the `sync` slot so the cloned
            // sender's `query_layout_result` returns the configured snapshot.
            *self.cloned.lock().unwrap() = true;
            Box::new(FakeSender {
                has_sync: self.has_sync,
                sync: self.sync.clone(),
                wire_fired: self.wire_fired.clone(),
                cloned: self.cloned.clone(),
                mouse_events: self.mouse_events.clone(),
                inputs: self.inputs.clone(),
                tab_switches: self.tab_switches.clone(),
                panic_on_tab: self.panic_on_tab,
                toggles: self.toggles.clone(),
                created: self.created.clone(),
                creates: self.creates.clone(),
                teardown: self.teardown.clone(),
                refuse_controls: self.refuse_controls,
            })
        }
        fn relay_teardown_flag(&self) -> Option<Arc<AtomicBool>> {
            self.teardown.clone()
        }
    }

    fn a_snapshot() -> LayoutSnapshot {
        LayoutSnapshot {
            tabs: vec![TabSnapshot {
                tab_id: 1,
                position: 0,
                name: "main".into(),
                active: true,
                has_bell: false,
                panes_to_hide: 0,
                fullscreen_active: false,
                floating_panes_visible: false,
                panes: vec![],
            }],
        }
    }

    /// B1 out-of-band fast-path (`has_sync_layout() == true`, herdr): the dispatch
    /// runs `query_layout_result` on the blocking pool (via `box_clone` +
    /// `spawn_blocking`) and fulfills the reply from there — NO in-flight query is
    /// armed and NO wire action is fired. Needs a runtime for `spawn_blocking`.
    #[tokio::test]
    async fn sync_layout_fulfills_via_spawn_blocking_without_wire_actions() {
        let wire_fired = Arc::new(Mutex::new(false));
        let cloned = Arc::new(Mutex::new(false));
        let mut sender = FakeSender {
            has_sync: true,
            sync: Arc::new(Mutex::new(Some(Ok(a_snapshot())))),
            wire_fired: wire_fired.clone(),
            cloned: cloned.clone(),
            ..FakeSender::plain()
        };
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let (query_tx, query_rx) = std::sync::mpsc::channel::<InFlightQuery>();

        handle_query_layout(&mut sender, &query_tx, reply_tx, 0, "s");

        // The reply is fulfilled from the blocking pool — await it.
        let snap = reply_rx
            .await
            .expect("reply sent from spawn_blocking")
            .expect("ok snapshot");
        assert_eq!(snap.tabs.len(), 1);
        // The sender was cloned to move it onto the blocking pool.
        assert!(
            *cloned.lock().unwrap(),
            "sync-layout path must box_clone the sender for spawn_blocking"
        );
        // No wire action fired and no in-flight query armed.
        assert!(
            !*wire_fired.lock().unwrap(),
            "fast-path must not fire the in-band query_layout() wire action"
        );
        assert!(
            query_rx.try_recv().is_err(),
            "fast-path must not hand an InFlightQuery to the render thread"
        );
    }

    /// In-band (zellij) path (`has_sync_layout() == false`): arms an in-flight
    /// query AND fires the wire action; the reply stays pending (the render thread
    /// fulfills it later). Byte-identical to the pre-B1 behaviour — no
    /// `query_layout_result` call, no thread-hop.
    #[test]
    fn query_layout_result_none_arms_in_flight_and_fires_wire() {
        let wire_fired = Arc::new(Mutex::new(false));
        let mut sender = FakeSender {
            wire_fired: wire_fired.clone(),
            ..FakeSender::plain()
        };
        let (reply_tx, mut reply_rx) =
            tokio::sync::oneshot::channel::<anyhow::Result<LayoutSnapshot>>();
        let (query_tx, query_rx) = std::sync::mpsc::channel::<InFlightQuery>();

        handle_query_layout(&mut sender, &query_tx, reply_tx, 42, "s");

        // An InFlightQuery was handed to the render thread, carrying our seq.
        let q = query_rx.try_recv().expect("InFlightQuery armed");
        assert_eq!(q.seq, 42);
        assert!(q.tabs.is_none(), "fresh in-flight query has no tabs yet");
        // The wire action was fired.
        assert!(
            *wire_fired.lock().unwrap(),
            "in-band path must fire the query_layout() wire action"
        );
        // The reply is owned by the render thread now (moved into InFlightQuery),
        // so the inbound side never fulfilled it directly.
        assert!(
            matches!(
                reply_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "reply stays pending — the render thread fulfills it from the Log pair"
        );
        drop(q); // keeps the moved reply alive until here
    }

    // ─── handle_mouse_frame gate tests ───────────────────────────────────────

    #[test]
    fn mouse_frame_forwards_within_grid() {
        let mut sender = FakeSender::plain();
        let events = sender.mouse_events.clone();
        let m = MouseInput {
            kind: MouseKind::WheelUp as i32,
            col: 10,
            row: 5,
        };
        handle_mouse_frame(&mut sender, &m, false, 24, 80, "s");
        assert_eq!(
            events.lock().unwrap().as_slice(),
            &[(MuxMouseKind::WheelUp, 10, 5)]
        );
    }

    #[test]
    fn mouse_frame_maps_wheel_down() {
        let mut sender = FakeSender::plain();
        let events = sender.mouse_events.clone();
        let m = MouseInput {
            kind: MouseKind::WheelDown as i32,
            col: 0,
            row: 0,
        };
        handle_mouse_frame(&mut sender, &m, false, 24, 80, "s");
        assert_eq!(
            events.lock().unwrap().as_slice(),
            &[(MuxMouseKind::WheelDown, 0, 0)]
        );
    }

    /// Wheel scroll moves what this viewer is looking at, so a read-only token
    /// may send it — and it arrives unchanged, at the coordinates it named.
    #[test]
    fn wheel_mouse_frame_forwarded_for_read_only_token() {
        for (kind, expected) in [
            (MouseKind::WheelUp, MuxMouseKind::WheelUp),
            (MouseKind::WheelDown, MuxMouseKind::WheelDown),
        ] {
            let mut sender = FakeSender::plain();
            let events = sender.mouse_events.clone();
            let m = MouseInput {
                kind: kind as i32,
                col: 1,
                row: 1,
            };
            handle_mouse_frame(&mut sender, &m, true, 24, 80, "s");
            assert_eq!(
                events.lock().unwrap().as_slice(),
                &[(expected, 1, 1)],
                "a read-only viewer may scroll with the wheel"
            );
        }
    }

    /// A non-wheel mouse class — click, press, release, drag — lands in the
    /// pane's application exactly like a keystroke, so a read-only token must
    /// never get one through.
    ///
    /// `MouseKind` in `muxr/v1/terminal.proto` carries only the two wheel kinds
    /// at this revision, so the frame is built the way a click from a client that
    /// knows more kinds arrives on the wire: a `kind` value outside the wheel
    /// allow-list. That is also the case the gate must fail closed on — reading
    /// the raw field rather than the generated accessor, which would have mapped
    /// each of these onto wheel-up and forwarded it.
    #[test]
    fn non_wheel_mouse_frame_dropped_for_read_only_token() {
        for kind in [2, 3, 7, -1, i32::MAX] {
            let mut sender = FakeSender::plain();
            let events = sender.mouse_events.clone();
            let m = MouseInput {
                kind,
                col: 1,
                row: 1,
            };
            handle_mouse_frame(&mut sender, &m, true, 24, 80, "s");
            assert!(
                events.lock().unwrap().is_empty(),
                "read-only must drop a non-wheel mouse frame (kind={kind})"
            );
        }
    }

    #[test]
    fn mouse_frame_dropped_outside_grid() {
        // col == grid_cols and row == grid_rows are both out of range
        // (coordinates are zero-based).
        let mut sender = FakeSender::plain();
        let events = sender.mouse_events.clone();
        for (col, row) in [(80u32, 0u32), (0, 24), (9999, 9999)] {
            let m = MouseInput {
                kind: MouseKind::WheelUp as i32,
                col,
                row,
            };
            handle_mouse_frame(&mut sender, &m, false, 24, 80, "s");
        }
        assert!(events.lock().unwrap().is_empty());
    }

    #[test]
    fn only_the_wheel_kinds_are_wheel_class() {
        assert!(is_wheel_kind(MouseKind::WheelUp as i32));
        assert!(is_wheel_kind(MouseKind::WheelDown as i32));
        // Anything this build does not recognise fails closed, including the
        // values a click class would occupy.
        for other in [-1, 2, 3, i32::MAX, i32::MIN] {
            assert!(
                !is_wheel_kind(other),
                "kind={other} must not be wheel-class"
            );
        }
    }

    // ─── handle_input_frame gate tests ───────────────────────────────────────

    /// Input is the frame a read-only token never gets to send: the bytes are
    /// typed into the focused pane's application. It stays dropped while the view
    /// moves, resize and wheel scroll are applied.
    #[test]
    fn input_frame_dropped_for_read_only_token() {
        let mut sender = FakeSender::plain();
        let inputs = sender.inputs.clone();
        handle_input_frame(&mut sender, b"rm -rf ~\r".to_vec(), true, "s");
        assert!(
            inputs.lock().unwrap().is_empty(),
            "a read-only token must never inject input"
        );
    }

    #[test]
    fn input_frame_forwarded_for_read_write_token() {
        let mut sender = FakeSender::plain();
        let inputs = sender.inputs.clone();
        handle_input_frame(&mut sender, b"ls\r".to_vec(), false, "s");
        assert_eq!(inputs.lock().unwrap().as_slice(), &[b"ls\r".to_vec()]);
    }

    #[test]
    fn oversized_input_frame_dropped() {
        let mut sender = FakeSender::plain();
        let inputs = sender.inputs.clone();
        handle_input_frame(
            &mut sender,
            vec![b'x'; MAX_INPUT_FRAME_BYTES + 1],
            false,
            "s",
        );
        assert!(
            inputs.lock().unwrap().is_empty(),
            "one frame must not push an unbounded write into the session"
        );
    }

    // ─── Resize floor ─────────────────────────────────────────────────────────

    /// Exercises `floored_resize` directly — the live-resize path, repeatable
    /// at will inside an open stream, unlike the one-shot attach geometry.
    #[test]
    fn floored_resize_floors_caps_and_passes_through() {
        // The degenerate case this card exists to block: a live Resize frame
        // carrying 1×1 reaches the sender floored, not verbatim.
        let degenerate = crate::proto::Resize { rows: 1, cols: 1 };
        assert_eq!(
            floored_resize(&degenerate),
            (
                crate::relay::MIN_TERMINAL_ROWS,
                crate::relay::MIN_TERMINAL_COLS
            )
        );

        // A normal value passes through unchanged.
        let normal = crate::proto::Resize { rows: 24, cols: 80 };
        assert_eq!(floored_resize(&normal), (24, 80));

        // The upper cap still applies.
        let oversized = crate::proto::Resize {
            rows: 65535,
            cols: 65535,
        };
        assert_eq!(
            floored_resize(&oversized),
            (
                crate::relay::MAX_TERMINAL_DIM,
                crate::relay::MAX_TERMINAL_DIM
            )
        );
    }

    // ─── Read-only boundary: routed controls ─────────────────────────────────

    fn a_toggle() -> RelayControl {
        RelayControl::ToggleFullscreen {
            pane: PaneRef::terminal(1),
            hint: None,
            reply: None,
        }
    }

    /// One of each relay-routed create, with a throwaway reply channel.
    fn the_creates() -> Vec<RelayControl> {
        vec![
            RelayControl::NewPane {
                floating: false,
                name: None,
                direction: None,
                reply: tokio::sync::oneshot::channel().0,
            },
            RelayControl::NewTab {
                name: None,
                reply: tokio::sync::oneshot::channel().0,
            },
            RelayControl::CreateSpace {
                label: None,
                reply: tokio::sync::oneshot::channel().0,
            },
        ]
    }

    /// The three creates add structure every client sees, so they sit on the
    /// denied side of the boundary with the fullscreen toggle.
    #[test]
    fn read_only_denies_the_creates() {
        let denied: Vec<_> = the_creates().iter().map(read_only_denies).collect();
        assert_eq!(
            denied,
            vec![Some("NewPane"), Some("NewTab"), Some("CreateSpace")]
        );
    }

    /// `gate_control` drops every create for a read-only token (its reply is
    /// dropped with it, which the RPC reads as "nothing created") and passes
    /// each one through for a read-write token.
    #[test]
    fn gate_control_drops_the_creates_for_read_only_token() {
        for cmd in the_creates() {
            assert!(gate_control(Some(cmd), true, "s").is_none());
        }
        for cmd in the_creates() {
            assert!(gate_control(Some(cmd), false, "s").is_some());
        }
    }

    /// A landed create leaves the connection on the new pane: focus, tab and
    /// space are all taken from the create's answer.
    #[test]
    fn record_created_view_tracks_the_new_pane_tab_and_space() {
        let mut state = RelayViewState {
            active_tab: Some(1),
            focused_pane: Some(PaneRef::terminal(2)),
            current_space: None,
        };
        record_created_view(
            &mut state,
            &CreatedView {
                space_id: "ws-b".into(),
                tab_id: 7,
                pane: PaneRef::terminal(42),
            },
        );
        assert_eq!(state.focused_pane, Some(PaneRef::terminal(42)));
        assert_eq!(state.active_tab, Some(7));
        assert_eq!(state.current_space.as_deref(), Some("ws-b"));
    }

    /// The control half of the boundary, one assertion per variant: the three
    /// view moves and the layout read are a read-only token's to make, while the
    /// fullscreen toggle — which rewrites the layout every client on the tab sees
    /// — is not (the creates are covered by `read_only_denies_the_creates`).
    #[test]
    fn read_only_denies_the_fullscreen_toggle_but_not_the_view_moves() {
        assert!(read_only_denies(&RelayControl::SwitchTab(3)).is_none());
        assert!(read_only_denies(&RelayControl::FocusPane(PaneRef::terminal(9))).is_none());

        let (reply, _rx) = tokio::sync::oneshot::channel();
        assert!(
            read_only_denies(&RelayControl::SwitchSpace {
                workspace_id: "ws-2".into(),
                reply,
            })
            .is_none()
        );

        let (reply, _rx) = tokio::sync::oneshot::channel();
        assert!(read_only_denies(&RelayControl::QueryLayout { reply }).is_none());

        assert_eq!(read_only_denies(&a_toggle()), Some("ToggleFullscreen"));
    }

    /// `gate_control` is what the inbound loop actually calls, so this is the
    /// shipped behaviour: a read-only token's `ToggleFullscreen` never reaches
    /// the arm that would send it, and a read-write token's does.
    #[test]
    fn gate_control_drops_toggle_fullscreen_for_read_only_token() {
        assert!(
            gate_control(Some(a_toggle()), true, "s").is_none(),
            "read-only must not reach the fullscreen toggle"
        );
        assert!(matches!(
            gate_control(Some(a_toggle()), false, "s"),
            Some(RelayControl::ToggleFullscreen { .. })
        ));
    }

    /// The moves a viewer is allowed reach their arms unchanged on a read-only
    /// token — this is what makes the app's FocusPane navigation work.
    #[test]
    fn gate_control_passes_the_view_moves_for_read_only_token() {
        assert!(matches!(
            gate_control(Some(RelayControl::SwitchTab(3)), true, "s"),
            Some(RelayControl::SwitchTab(3))
        ));
        assert!(matches!(
            gate_control(Some(RelayControl::FocusPane(PaneRef::terminal(9))), true, "s"),
            Some(RelayControl::FocusPane(p)) if p == PaneRef::terminal(9)
        ));

        let (reply, _rx) = tokio::sync::oneshot::channel();
        assert!(matches!(
            gate_control(
                Some(RelayControl::SwitchSpace {
                    workspace_id: "ws-2".into(),
                    reply,
                }),
                true,
                "s",
            ),
            Some(RelayControl::SwitchSpace { .. })
        ));

        let (reply, _rx) = tokio::sync::oneshot::channel();
        assert!(matches!(
            gate_control(Some(RelayControl::QueryLayout { reply }), true, "s"),
            Some(RelayControl::QueryLayout { .. })
        ));

        // A closed control channel still means "nothing to route".
        assert!(gate_control(None, true, "s").is_none());
    }

    // ── run_sender_op (blocking-pool control ops) ───────────────────────────

    /// Happy path: the op runs on the blocking pool, its effect is applied, the
    /// sender comes back usable, and the result is surfaced.
    #[tokio::test]
    async fn run_sender_op_returns_sender_and_result() {
        let fake = FakeSender::plain();
        let tabs = fake.tab_switches.clone();

        let (returned, res) = run_sender_op(Box::new(fake), |s| s.go_to_tab(7)).await;
        assert!(res.is_ok(), "op result must be surfaced: {res:?}");

        // The sender must come back and remain usable for the next control op.
        let mut sender = returned.expect("sender must be returned on success");
        sender.go_to_tab(9).unwrap();
        assert_eq!(*tabs.lock().unwrap(), vec![7, 9]);
    }

    /// Panic path: a panicking op (JoinError) loses the sender — `(None, Err)`
    /// — which is exactly what the SwitchTab/FocusPane/SwitchSpace arms key
    /// their tear-down branch on.
    #[tokio::test]
    async fn run_sender_op_panicking_op_returns_none_and_err() {
        let mut fake = FakeSender::plain();
        fake.panic_on_tab = true;

        let (returned, res) = run_sender_op(Box::new(fake), |s| s.go_to_tab(1)).await;
        assert!(returned.is_none(), "a panicked op must lose the sender");
        assert!(res.is_err(), "a panicked op must surface an error");
    }

    // ─── Reader-end teardown (real inbound_loop, real reader thread) ─────────
    //
    // `inbound_loop` is driven for real: a `Streaming<ClientFrame>` over a body
    // that never yields (a client that keeps its request side open and silent),
    // a real `render_loop` thread over a scripted receiver, and the real
    // `ShutdownGuard`. Only the multiplexer ends are fakes.

    use super::super::reader::render_loop;
    use crate::multiplexer::{
        ActionAck, DualHandle, MuxReceiver, MuxServerMsg, ResizeDir, ResizeKind, ScrollDir,
    };
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    /// A request body that stays open forever and never carries a frame.
    struct SilentBody;

    impl http_body::Body for SilentBody {
        type Data = bytes::Bytes;
        type Error = tonic::Status;
        fn poll_frame(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            std::task::Poll::Pending
        }
    }

    /// A request body that ends immediately: the client closed its side.
    struct ClosedBody;

    impl http_body::Body for ClosedBody {
        type Data = bytes::Bytes;
        type Error = tonic::Status;
        fn poll_frame(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            std::task::Poll::Ready(None)
        }
    }

    /// Yields the script, then parks for `park` and reports a closed stream.
    struct ScriptedRx {
        msgs: std::collections::VecDeque<MuxServerMsg>,
        park: Duration,
    }

    impl MuxReceiver for ScriptedRx {
        fn recv(&mut self) -> Option<MuxServerMsg> {
            match self.msgs.pop_front() {
                Some(m) => Some(m),
                None => {
                    std::thread::sleep(self.park);
                    None
                }
            }
        }
    }

    /// A backend whose only live answer is the fullscreen context: `ctx` is
    /// what `pane_fullscreen_context` returns (`Err` carries the message), and
    /// every other method is unreachable in these tests.
    #[derive(Debug, Default)]
    struct NoBackend {
        ctx: Option<Result<PaneFullscreenContext, String>>,
        /// When set (and `ctx` is not), `pane_fullscreen_context` answers from
        /// this layout like the zellij backend does — the target's own tab, and
        /// the relay's tracked focus located in the same read.
        snapshot: Option<LayoutSnapshot>,
        /// How long `pane_fullscreen_context` blocks before answering.
        query_delay: Duration,
        /// Every `relay_focus` a `pane_fullscreen_context` query was given.
        seen_relay_focus: Mutex<Vec<Option<PaneRef>>>,
        /// The attach `open_attach` hands out, once (`attach_relay` tests).
        attach: Handoff,
    }

    /// A one-shot [`DualHandle`] slot (the handle is not `Debug`).
    #[derive(Default)]
    struct Handoff(Mutex<Option<DualHandle>>);

    impl std::fmt::Debug for Handoff {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Handoff")
        }
    }

    impl NoBackend {
        fn with_context(ctx: PaneFullscreenContext) -> Self {
            NoBackend {
                ctx: Some(Ok(ctx)),
                ..NoBackend::default()
            }
        }

        fn with_snapshot(snapshot: LayoutSnapshot) -> Self {
            NoBackend {
                snapshot: Some(snapshot),
                ..NoBackend::default()
            }
        }
    }

    impl MuxBackend for NoBackend {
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
        fn rename_tab(&self, _: &str, _: u64, _: String) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn query_layout(&self, _: &str) -> anyhow::Result<LayoutSnapshot> {
            // `attach_relay` reads the layout once to seed its view state and
            // tolerates a failure; no test here depends on the answer.
            Err(anyhow::anyhow!("no layout in this fake"))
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
        fn pane_fullscreen_context(
            &self,
            _: &str,
            pane: PaneRef,
            relay_focus: Option<PaneRef>,
        ) -> anyhow::Result<PaneFullscreenContext> {
            self.seen_relay_focus.lock().unwrap().push(relay_focus);
            std::thread::sleep(self.query_delay);
            match (&self.ctx, &self.snapshot) {
                (Some(Ok(ctx)), _) => Ok(*ctx),
                (Some(Err(message)), _) => Err(anyhow::anyhow!(message.clone())),
                (None, Some(snapshot)) => Ok(PaneFullscreenContext::from_snapshot(
                    snapshot,
                    pane,
                    relay_focus,
                )),
                (None, None) => unimplemented!(),
            }
        }
        fn open_attach(&self, _: &str, _: u16, _: u16, _: bool) -> anyhow::Result<DualHandle> {
            self.attach
                .0
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow::anyhow!("no attach staged"))
        }
        fn go_to_tab(&self, _: &str, _: u64) -> anyhow::Result<ActionAck> {
            unimplemented!()
        }
        fn backend_version(&self) -> String {
            "none".to_owned()
        }
    }

    type Outbound = mpsc::Receiver<Result<crate::proto::ServerFrame, tonic::Status>>;

    /// Everything a test needs to watch one relay's teardown from outside.
    struct Rig {
        task: tokio::task::JoinHandle<()>,
        clients: crate::client_count::SessionClients,
        control: ControlRegistry,
        view_state: ViewStateRegistry,
        attach_registry: super::super::AttachRegistry,
        key: super::super::AttachKey,
        outbound: Outbound,
    }

    /// Spawn a real `inbound_loop` + reader thread. The reader runs `script`,
    /// then parks `park` and sees its stream close.
    fn spawn_rig(script: Vec<MuxServerMsg>, park: Duration, client_ends: bool) -> Rig {
        spawn_rig_with(
            script,
            park,
            client_ends,
            NoBackend::default(),
            FakeSender::plain(),
        )
    }

    /// [`spawn_rig`] with a chosen backend and relay sender.
    fn spawn_rig_with(
        script: Vec<MuxServerMsg>,
        park: Duration,
        client_ends: bool,
        backend: NoBackend,
        sender: FakeSender,
    ) -> Rig {
        let receiver: Box<dyn MuxReceiver> = Box::new(ScriptedRx {
            msgs: script.into(),
            park,
        });
        spawn_rig_on(receiver, client_ends, backend, sender)
    }

    /// [`spawn_rig_with`] over a caller-built receiver.
    fn spawn_rig_on(
        receiver: Box<dyn MuxReceiver>,
        client_ends: bool,
        backend: NoBackend,
        sender: FakeSender,
    ) -> Rig {
        let clients = crate::client_count::SessionClients::new();
        let client_guard = clients.attach("s");
        let control: ControlRegistry = Arc::new(dashmap::DashMap::new());
        let view_state: ViewStateRegistry = Arc::new(dashmap::DashMap::new());
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel::<RelayControl>();
        control.insert(
            "conn-1".into(),
            super::super::ControlEntry {
                session: "s".into(),
                sender: ctrl_tx.clone(),
                read_only: false,
                view_only: false,
            },
        );

        let attach_registry = super::super::AttachRegistry::new();
        let key = super::super::AttachKey::new(Some("tok"), "instance-1").expect("key");
        let (lease, _) = attach_registry.register(
            Some(key.clone()),
            "conn-1",
            super::super::next_attach_arrival(),
        );

        let (tx, outbound) = mpsc::channel(8);
        let stop = Arc::new(AtomicBool::new(false));
        let (query_tx, query_rx) = std::sync::mpsc::channel::<InFlightQuery>();
        let reader_stop = stop.clone();
        let reader =
            std::thread::spawn(move || render_loop(receiver, tx, reader_stop, "s", query_rx));
        let guard = ShutdownGuard {
            stop,
            nudge: Box::new(FakeSender::plain()),
            reader: Some(reader),
            rows: 24,
            cols: 80,
            read_only: false,
            session: "s".into(),
        };

        let decoder = tonic_prost::ProstDecoder::<ClientFrame>::new(Default::default());
        let inbound = if client_ends {
            Streaming::<ClientFrame>::new_request(decoder, ClosedBody, None, None)
        } else {
            Streaming::<ClientFrame>::new_request(decoder, SilentBody, None, None)
        };
        let task = tokio::spawn(inbound_loop(
            inbound,
            Box::new(sender),
            Arc::new(backend),
            guard,
            "s".into(),
            "conn-1".into(),
            false,
            false,
            (24, 80),
            // No token: the periodic re-validation is not what this exercises.
            None,
            client_guard,
            ctrl_rx,
            control.clone(),
            clients.clone(),
            query_tx,
            view_state.clone(),
            lease,
        ));
        Rig {
            task,
            clients,
            control,
            view_state,
            attach_registry,
            key,
            outbound,
        }
    }

    /// The reader ends (backend stream closed) while the client keeps its
    /// request side open: the inbound task must tear the relay down rather than
    /// idle until the client or the transport gives up.
    #[tokio::test]
    async fn reader_end_with_open_client_stream_tears_the_relay_down() {
        let rig = spawn_rig(vec![], Duration::from_millis(50), false);
        assert_eq!(rig.clients.count("s"), 1);

        let done = tokio::time::timeout(Duration::from_secs(3), rig.task).await;
        assert!(
            done.is_ok(),
            "inbound task still running 3s after the reader thread exited: \
             client count={}, control entries={}, view-state entries={}, \
             attach key held={:?}",
            rig.clients.count("s"),
            rig.control.len(),
            rig.view_state.len(),
            rig.attach_registry.holder(&rig.key)
        );
        assert_eq!(rig.clients.count("s"), 0);
        assert!(rig.control.is_empty() && rig.view_state.is_empty());
        assert!(rig.attach_registry.holder(&rig.key).is_none());
        drop(rig.outbound);
    }

    /// Wait for the task to finish, then assert every teardown effect landed.
    async fn assert_torn_down(rig: Rig, what: &str) {
        let done = tokio::time::timeout(Duration::from_secs(3), rig.task).await;
        assert!(done.is_ok(), "{what}: inbound task did not finish");
        assert!(
            done.unwrap().is_ok(),
            "{what}: inbound task must finish without panicking"
        );
        assert_eq!(rig.clients.count("s"), 0, "{what}: client count");
        assert!(rig.control.is_empty(), "{what}: control entry removed");
        assert!(
            rig.attach_registry.holder(&rig.key).is_none(),
            "{what}: attach key released"
        );
        drop(rig.outbound);
    }

    /// Reader exits on a session `Exit` event (the frame is delivered first).
    #[tokio::test]
    async fn session_exit_tears_the_relay_down() {
        let script = vec![MuxServerMsg::Event(crate::multiplexer::MuxEvent::Exit {
            reason: "bye".into(),
        })];
        let rig = spawn_rig(script, Duration::from_millis(0), false);
        assert_torn_down(rig, "session exit").await;
    }

    /// Reader exits because the response receiver was dropped (failed send).
    #[tokio::test]
    async fn outbound_dropped_tears_the_relay_down() {
        let mut rig = spawn_rig(
            vec![MuxServerMsg::Render(b"x".to_vec())],
            Duration::from_millis(0),
            false,
        );
        rig.outbound.close();
        // Drain whatever was queued so the next send observes the closed channel.
        while rig.outbound.try_recv().is_ok() {}
        assert_torn_down(rig, "outbound dropped").await;
    }

    /// Client ends its request side while the reader is still alive: the
    /// pre-existing path still tears down, and the reader thread is joined.
    #[tokio::test]
    async fn client_end_tears_the_relay_down() {
        let rig = spawn_rig(vec![], Duration::from_millis(500), true);
        assert_torn_down(rig, "client end").await;
    }

    /// A newer attach of the same key evicts this relay while its reader runs:
    /// teardown runs once, and the successor keeps its slot.
    #[tokio::test]
    async fn eviction_tears_the_relay_down_and_successor_keeps_slot() {
        let rig = spawn_rig(vec![], Duration::from_millis(500), false);
        let (successor, evicted) = rig.attach_registry.register(
            Some(rig.key.clone()),
            "conn-2",
            super::super::next_attach_arrival(),
        );
        assert_eq!(evicted.as_deref(), Some("conn-1"));

        let done = tokio::time::timeout(Duration::from_secs(3), rig.task).await;
        assert!(done.is_ok(), "evicted inbound task did not finish");
        assert_eq!(rig.clients.count("s"), 0);
        assert_eq!(
            rig.attach_registry.holder(&rig.key).as_deref(),
            Some("conn-2"),
            "the successor must keep the key"
        );
        drop(successor);
        drop(rig.outbound);
    }

    // ─── Relay-routed creates through the real inbound loop ──────────────────

    /// Spawn a live rig whose sender answers creates as `sender` says, with a
    /// view-state slot for `conn-1`, and return it plus that relay's control
    /// sender.
    fn create_rig(sender: FakeSender) -> (Rig, mpsc::UnboundedSender<RelayControl>) {
        // Park long enough that the reader outlives the test body; each test
        // then waits for the relay's own teardown (reader end) instead of
        // aborting it mid-flight.
        let rig = spawn_rig_with(
            vec![],
            Duration::from_millis(1500),
            false,
            NoBackend::default(),
            sender,
        );
        rig.view_state.insert(
            "conn-1".into(),
            super::super::ViewStateEntry {
                session: "s".into(),
                state: RelayViewState::default(),
            },
        );
        let tx = rig
            .control
            .get("conn-1")
            .map(|entry| entry.sender.clone())
            .expect("the rig registers conn-1");
        (rig, tx)
    }

    /// A routed NewPane reaches THIS relay's sender with the request's fields,
    /// is replied with the created view, and leaves the relay's view state on
    /// the new pane (its tab and space too).
    #[tokio::test]
    async fn routed_new_pane_reaches_the_sender_replies_and_tracks_the_new_pane() {
        let view = CreatedView {
            space_id: "ws-b".into(),
            tab_id: 7,
            pane: PaneRef::terminal(42),
        };
        let sender = FakeSender {
            created: Some(view.clone()),
            ..FakeSender::plain()
        };
        let creates = sender.creates.clone();
        let (rig, tx) = create_rig(sender);

        let (reply, reply_rx) = tokio::sync::oneshot::channel();
        tx.send(RelayControl::NewPane {
            floating: false,
            name: Some("build".into()),
            direction: Some(crate::multiplexer::SplitDirection::Down),
            reply,
        })
        .unwrap();
        let answered = tokio::time::timeout(Duration::from_secs(3), reply_rx)
            .await
            .expect("the relay must answer")
            .expect("the reply must not be dropped")
            .expect("the create must succeed");

        assert_eq!(answered, CreateOutcome::Attached(view));
        assert_eq!(
            *creates.lock().unwrap(),
            vec!["new_pane floating=false name=Some(\"build\") direction=Down".to_owned()]
        );
        let state = rig.view_state.get("conn-1").unwrap().state.clone();
        assert_eq!(state.focused_pane, Some(PaneRef::terminal(42)));
        assert_eq!(state.active_tab, Some(7));
        assert_eq!(state.current_space.as_deref(), Some("ws-b"));
        let _ = tokio::time::timeout(Duration::from_secs(5), rig.task).await;
    }

    /// A sender without per-connection creates (zellij, the trait default)
    /// answers `CreateUnsupported` — which the RPC turns into the backend path —
    /// and leaves the relay's view state untouched.
    #[tokio::test]
    async fn routed_create_on_a_sender_without_creates_replies_unsupported() {
        let (rig, tx) = create_rig(FakeSender::plain());

        for (cmd, rx) in [
            {
                let (reply, rx) = tokio::sync::oneshot::channel();
                (RelayControl::NewTab { name: None, reply }, rx)
            },
            {
                let (reply, rx) = tokio::sync::oneshot::channel();
                (RelayControl::CreateSpace { label: None, reply }, rx)
            },
        ] {
            tx.send(cmd).unwrap();
            let answered = tokio::time::timeout(Duration::from_secs(3), rx)
                .await
                .expect("the relay must answer")
                .expect("the reply must not be dropped");
            let err = answered.expect_err("no per-connection create here");
            assert!(CreateUnsupported::is(&err), "{err:#}");
        }

        let state = rig.view_state.get("conn-1").unwrap().state.clone();
        assert_eq!(state.focused_pane, None);
        assert_eq!(state.active_tab, None);
        assert_eq!(state.current_space, None);
        let _ = tokio::time::timeout(Duration::from_secs(5), rig.task).await;
    }

    // ─── Relay-initiated end: the teardown flag ──────────────────────────────

    /// A receiver that, like herdr's, ends its stream only once the relay tears
    /// it down, and records whether the backend's teardown flag was already
    /// raised at that moment (giving up after 3 s with whatever it saw).
    struct TeardownWatchRx {
        flag: Arc<AtomicBool>,
        raised_at_end: Arc<Mutex<Option<bool>>>,
    }

    impl MuxReceiver for TeardownWatchRx {
        fn recv(&mut self) -> Option<MuxServerMsg> {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while !self.flag.load(std::sync::atomic::Ordering::SeqCst)
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            *self.raised_at_end.lock().unwrap() =
                Some(self.flag.load(std::sync::atomic::Ordering::SeqCst));
            None
        }
    }

    /// The client detaches: the relay ends the stream itself, so the backend's
    /// teardown flag must be raised BEFORE the reader's stream ends — that is
    /// what lets herdr's pane-exit probe skip the control round trip. Fails
    /// without the inbound loop's teardown signal (the flag is never raised).
    #[tokio::test]
    async fn a_relay_initiated_end_raises_the_teardown_flag_before_the_stream_ends() {
        let flag = Arc::new(AtomicBool::new(false));
        let raised_at_end = Arc::new(Mutex::new(None));
        let receiver: Box<dyn MuxReceiver> = Box::new(TeardownWatchRx {
            flag: Arc::clone(&flag),
            raised_at_end: Arc::clone(&raised_at_end),
        });
        let sender = FakeSender {
            teardown: Some(Arc::clone(&flag)),
            ..FakeSender::plain()
        };

        // `client_ends`: the client closes its request stream at once.
        let rig = spawn_rig_on(receiver, true, NoBackend::default(), sender);
        tokio::time::timeout(Duration::from_secs(10), rig.task)
            .await
            .expect("the relay must tear down")
            .expect("the inbound task must not panic");

        assert_eq!(
            *raised_at_end.lock().unwrap(),
            Some(true),
            "the teardown flag must be raised before the reader's stream ends"
        );
    }

    // ─── Fullscreen toggle resolution ────────────────────────────────────────
    //
    // `toggle_fullscreen_once` is driven with a backend that answers a fixed
    // live context and the recording `FakeSender`: `toggles` empty ⇒ no action
    // was sent. The action SEQUENCE each applied hint produces (toggle only vs
    // focus + toggle, hide, fill, and the focus move skipped for the relay's
    // own focus) is pinned in `multiplexer::zellij`'s tests.

    use crate::multiplexer::PaneSnapshot;

    const RELAY_ON_TAB_2: RelayTabView = RelayTabView {
        focused_pane: None,
        active_tab: Some(2),
    };

    fn live(
        exists: bool,
        floating: bool,
        visible: bool,
        focused_floating: Option<PaneRef>,
        tab_fullscreen: bool,
    ) -> PaneFullscreenContext {
        // The target sits on tab 2. `tab_active: true` — the union flag says
        // "some client is on it", which must never be what allows an exit or a
        // hide; tests that need the relay on tab 2 say so with a relay view.
        PaneFullscreenContext {
            exists,
            is_floating: floating,
            floating_visible: visible,
            focused_floating,
            tab_fullscreen,
            tab_id: Some(2),
            tab_active: true,
            relay_focus_tab_id: None,
        }
    }

    /// Run one hint-less toggle against `ctx` with the relay on the target's
    /// tab; returns the outcome and every `toggle_fullscreen` call the sender
    /// saw.
    async fn toggle_against(
        ctx: Result<PaneFullscreenContext, String>,
        pane: PaneRef,
        hint: Option<FloatingHint>,
    ) -> (
        Result<FullscreenHint, String>,
        Vec<(PaneRef, FullscreenHint)>,
    ) {
        let (outcome, calls, _) = toggle_with(ctx, pane, hint, RELAY_ON_TAB_2).await;
        (outcome, calls)
    }

    /// A hint-less [`toggle_with`] under an explicit relay view.
    async fn toggle_against_view(
        ctx: Result<PaneFullscreenContext, String>,
        pane: PaneRef,
        view: RelayTabView,
    ) -> (
        Result<FullscreenHint, String>,
        Vec<(PaneRef, FullscreenHint)>,
        Vec<Option<PaneRef>>,
    ) {
        toggle_with(ctx, pane, None, view).await
    }

    /// Run one toggle against `ctx` under `view`; returns the applied hint (or
    /// the refusal), every `toggle_fullscreen` call the sender saw, and every
    /// `relay_focus` the backend query was asked to locate.
    async fn toggle_with(
        ctx: Result<PaneFullscreenContext, String>,
        pane: PaneRef,
        hint: Option<FloatingHint>,
        view: RelayTabView,
    ) -> (
        Result<FullscreenHint, String>,
        Vec<(PaneRef, FullscreenHint)>,
        Vec<Option<PaneRef>>,
    ) {
        let (outcome, calls, asked) = toggle_applied(ctx, pane, hint, view).await;
        (outcome.map(|applied| applied.hint), calls, asked)
    }

    /// [`toggle_with`], returning the whole [`AppliedToggle`].
    async fn toggle_applied(
        ctx: Result<PaneFullscreenContext, String>,
        pane: PaneRef,
        hint: Option<FloatingHint>,
        view: RelayTabView,
    ) -> (
        Result<AppliedToggle, String>,
        Vec<(PaneRef, FullscreenHint)>,
        Vec<Option<PaneRef>>,
    ) {
        let concrete = Arc::new(NoBackend {
            ctx: Some(ctx),
            ..NoBackend::default()
        });
        let backend: Arc<dyn MuxBackend> = concrete.clone();
        let mut sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let outcome =
            toggle_fullscreen_once(&mut sender, &backend, "s", pane, hint, view, None).await;
        let calls = toggles.lock().unwrap().clone();
        let asked = concrete.seen_relay_focus.lock().unwrap().clone();
        (outcome, calls, asked)
    }

    /// Exit on a fullscreen tab that IS the relay's active tab (located via the
    /// relay's tracked focused pane) → the exit toggle is sent against the
    /// relay's OWN focused pane (the fullscreen pane), not the caller's
    /// target, and the query was asked to locate exactly that focused pane.
    /// Without a tracked focus the exit is refused with nothing sent.
    #[tokio::test]
    async fn exit_refocuses_the_relays_own_fullscreen_pane_not_the_callers_target() {
        let pane = PaneRef::terminal(11);
        let focus = PaneRef::terminal(12);
        let ctx = PaneFullscreenContext {
            relay_focus_tab_id: Some(2),
            tab_active: false, // the union flag must not override the relay's view
            ..live(true, false, false, None, true)
        };
        let view = RelayTabView {
            focused_pane: Some(focus),
            active_tab: Some(9), // the located focus decides
        };
        let (outcome, calls, asked) = toggle_against_view(Ok(ctx), pane, view).await;
        let applied = outcome.expect("applied");
        assert!(applied.tab_fullscreen);
        assert_eq!(calls, vec![(focus, applied)]);
        assert_eq!(asked, vec![Some(focus)]);

        // No tracked focus (the relay is on the tab, by its tracked active tab):
        // refused — the caller's target is not a safe anchor to refocus.
        let ctx = PaneFullscreenContext {
            tab_active: false,
            ..live(true, false, false, None, true)
        };
        let (outcome, calls, _) = toggle_against_view(Ok(ctx), pane, RELAY_ON_TAB_2).await;
        assert_eq!(outcome, Err(RELAY_FOCUS_UNKNOWN.to_owned()));
        assert!(calls.is_empty());
    }

    /// An exit while the relay tracks no focused pane is refused with nothing
    /// sent, whichever way the relay's tab is known; a tap (tracked focus on
    /// the fullscreen pane) then lets the same exit through, anchored on it.
    #[tokio::test]
    async fn exit_with_no_tracked_focus_is_refused() {
        let target = PaneRef::terminal(24);
        let anchor = PaneRef::terminal(39);
        let ctx = PaneFullscreenContext {
            tab_active: false,
            ..live(true, false, false, None, true)
        };
        let (outcome, calls, _) = toggle_against_view(Ok(ctx), target, RELAY_ON_TAB_2).await;
        assert_eq!(outcome, Err(RELAY_FOCUS_UNKNOWN.to_owned()));
        assert!(calls.is_empty());

        let ctx = PaneFullscreenContext {
            relay_focus_tab_id: Some(2),
            tab_active: false,
            ..live(true, false, false, None, true)
        };
        let view = RelayTabView {
            focused_pane: Some(anchor),
            active_tab: Some(2),
        };
        let (outcome, calls, _) = toggle_against_view(Ok(ctx), target, view).await;
        let applied = outcome.expect("applied once the relay tracks its focus");
        assert!(applied.tab_fullscreen);
        assert_eq!(calls, vec![(anchor, applied)]);
    }

    /// Exit on a fullscreen tab that is NOT the relay's active tab → refused,
    /// NO action sent (the toggle would hit the relay's own active tab, and a
    /// GoToTab to chase the target risks an exit-status reply).
    #[tokio::test]
    async fn exit_on_a_fullscreen_tab_that_is_not_the_relays_active_tab_is_refused() {
        let pane = PaneRef::terminal(11);
        let refusal = "pane 11 is in another tab; switch to it first";

        // Located via the relay's focused pane (tab 1 ≠ target tab 2).
        let ctx = PaneFullscreenContext {
            relay_focus_tab_id: Some(1),
            ..live(true, false, false, None, true)
        };
        let view = RelayTabView {
            focused_pane: Some(PaneRef::terminal(3)),
            active_tab: Some(2), // the located focus decides
        };
        let (outcome, calls, _) = toggle_against_view(Ok(ctx), pane, view).await;
        assert_eq!(outcome.unwrap_err(), refusal);
        assert!(calls.is_empty(), "a refusal must send nothing: {calls:?}");

        // Via the relay's tracked active tab.
        let view = RelayTabView {
            focused_pane: None,
            active_tab: Some(1),
        };
        let (outcome, calls, _) =
            toggle_against_view(Ok(live(true, false, false, None, true)), pane, view).await;
        assert_eq!(outcome.unwrap_err(), refusal);
        assert!(calls.is_empty());
    }

    /// The union `active` flag alone never allows an exit or a hide — whatever
    /// it says, the relay's own evidence decides, and with none the toggle is
    /// refused.
    #[tokio::test]
    async fn union_active_flag_alone_never_allows() {
        let pane = PaneRef::terminal(11);
        let floating = PaneRef::terminal(5);
        for tab_active in [true, false] {
            let exit = PaneFullscreenContext {
                tab_active,
                ..live(true, false, false, None, true)
            };
            let hide = PaneFullscreenContext {
                tab_active,
                ..live(true, true, true, Some(floating), false)
            };
            for (ctx, target) in [(exit, pane), (hide, floating)] {
                // The relay knows neither its focus nor its tab.
                let (outcome, calls, _) =
                    toggle_against_view(Ok(ctx), target, RelayTabView::default()).await;
                assert_eq!(outcome.unwrap_err(), RELAY_TAB_UNKNOWN, "{ctx:?}");
                assert!(calls.is_empty());

                // The relay is on another tab.
                let elsewhere = RelayTabView {
                    focused_pane: None,
                    active_tab: Some(1),
                };
                let (outcome, calls, _) = toggle_against_view(Ok(ctx), target, elsewhere).await;
                assert_eq!(outcome.unwrap_err(), other_tab_refusal(target), "{ctx:?}");
                assert!(calls.is_empty());
            }
        }
    }

    /// The backend reports tab ids but the relay cannot place its own tab →
    /// the exit and the hide are refused with nothing sent. A tracked focus
    /// that no longer exists makes the tab unknown too: the older tracked tab
    /// does not stand in for it, even when it names the target's tab.
    #[tokio::test]
    async fn relay_tab_unknown_with_backend_tab_ids_is_refused() {
        let pane = PaneRef::terminal(11);
        let floating = PaneRef::terminal(5);
        let exit = live(true, false, false, None, true);
        let hide = live(true, true, true, Some(floating), false);
        assert_eq!(
            RELAY_TAB_UNKNOWN,
            "relay tab unknown; switch to the pane's tab first"
        );

        for (ctx, target) in [(exit, pane), (hide, floating)] {
            let (outcome, calls, _) =
                toggle_against_view(Ok(ctx), target, RelayTabView::default()).await;
            assert_eq!(outcome.unwrap_err(), RELAY_TAB_UNKNOWN);
            assert!(calls.is_empty(), "a refusal must send nothing: {calls:?}");

            // Tracked focus gone from the live read (relay_focus_tab_id None),
            // older tracked tab = the target's tab: still unknown.
            let vanished = RelayTabView {
                focused_pane: Some(PaneRef::terminal(40)),
                active_tab: Some(2),
            };
            let (outcome, calls, asked) = toggle_against_view(Ok(ctx), target, vanished).await;
            assert_eq!(outcome.unwrap_err(), RELAY_TAB_UNKNOWN);
            assert!(calls.is_empty());
            assert_eq!(asked, vec![Some(PaneRef::terminal(40))]);
        }

        // Enter and fill are not gated: their focus move switches tabs itself.
        let (outcome, calls, _) = toggle_against_view(
            Ok(live(true, false, false, None, false)),
            pane,
            RelayTabView::default(),
        )
        .await;
        assert!(outcome.is_ok());
        assert_eq!(calls.len(), 1);
    }

    /// A backend with no tab ids (herdr; the trait default) stays permissive:
    /// exit and hide apply with an empty relay view, and the tracked tab is
    /// left as it was.
    #[tokio::test]
    async fn backend_without_tab_ids_stays_permissive() {
        let pane = PaneRef::terminal(11);
        let floating = PaneRef::terminal(5);
        let no_tabs = |ctx: PaneFullscreenContext| PaneFullscreenContext {
            tab_id: None,
            tab_active: false,
            ..ctx
        };
        let exit = no_tabs(live(true, false, false, None, true));
        let hide = no_tabs(live(true, true, true, Some(floating), false));
        let enter = no_tabs(live(true, false, false, None, false));
        for (ctx, target) in [(exit, pane), (hide, floating), (enter, pane)] {
            let (outcome, calls, _) =
                toggle_applied(Ok(ctx), target, None, RelayTabView::default()).await;
            let applied = outcome.expect("permissive without tab ids");
            assert_eq!(applied.tab_after, TabAfter::Unchanged);
            assert_eq!(calls.len(), 1);

            let mut state = RelayViewState {
                active_tab: Some(7),
                ..RelayViewState::default()
            };
            record_applied_toggle(&mut state, target, &applied);
            assert_eq!(state.active_tab, Some(7), "{ctx:?}");
        }
    }

    /// The review's counterexample, end to end through the real `inbound_loop`
    /// against a zellij-like layout: SwitchTab(2); enter on a tab-3 pane (its
    /// focus move takes the relay to tab 3); hide the focused floating pane on
    /// tab 3 (clears the tracked focus); exit aimed at a pane on the fullscreen
    /// tab 2 → refused with nothing sent. Before the fix the stale `active_tab`
    /// (2) allowed the exit, and the toggle fullscreened the relay's real
    /// active pane on tab 3.
    #[tokio::test]
    async fn stale_active_tab_counterexample_is_refused() {
        let sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let tab_switches = sender.tab_switches.clone();
        let rig = spawn_rig_with(
            vec![],
            Duration::from_millis(2500),
            false,
            NoBackend::with_snapshot(two_tab_layout()),
            sender,
        );
        insert_view(&rig, RelayViewState::default());
        let ctrl = rig.control.get("conn-1").unwrap().sender.clone();

        ctrl.send(RelayControl::SwitchTab(2)).unwrap();
        // Enter on pane 31 (tab 3, not fullscreen).
        assert_eq!(routed_toggle(&ctrl, PaneRef::terminal(31)).await, Ok(()));
        assert_eq!(*tab_switches.lock().unwrap(), vec![2]);
        let state = view_of(&rig);
        assert_eq!(state.focused_pane, Some(PaneRef::terminal(31)));
        assert_eq!(
            state.active_tab,
            Some(3),
            "the enter records its destination"
        );

        // Hide the visible, focused floating pane 35 on tab 3 (the relay's tab).
        assert_eq!(routed_toggle(&ctrl, PaneRef::terminal(35)).await, Ok(()));
        let state = view_of(&rig);
        assert_eq!(
            state.focused_pane, None,
            "the hide hands focus to a tiled pane"
        );
        assert_eq!(state.active_tab, Some(3), "the hide does not move tabs");

        // Exit aimed at pane 21 on the fullscreen tab 2.
        assert_eq!(
            routed_toggle(&ctrl, PaneRef::terminal(21)).await,
            Err("pane 21 is in another tab; switch to it first".to_owned())
        );
        let sent: Vec<PaneRef> = toggles.lock().unwrap().iter().map(|(p, _)| *p).collect();
        assert_eq!(
            sent,
            vec![PaneRef::terminal(31), PaneRef::terminal(35)],
            "the refused exit must send nothing"
        );
        assert_torn_down(rig, "after the counterexample").await;
    }

    /// An enter into another tab records that tab, so a later exit there is
    /// allowed even once the tracked focus has been cleared by a hide.
    #[tokio::test]
    async fn enter_into_another_tab_records_it_so_a_later_exit_there_is_allowed() {
        let mut state = RelayViewState {
            active_tab: Some(2),
            ..RelayViewState::default()
        };
        let target = PaneRef::terminal(31);
        let enter = PaneFullscreenContext {
            tab_id: Some(3),
            ..live(true, false, false, None, false)
        };
        let applied = resolve_live_context(target, enter, RelayTabView::of(&state)).unwrap();
        assert_eq!(applied.tab_after, TabAfter::Known(3));
        record_applied_toggle(&mut state, target, &applied);
        assert_eq!(state.active_tab, Some(3));
        assert_eq!(state.focused_pane, Some(target));

        // Hide on tab 3: the live read locates the tracked focus there.
        let floating = PaneRef::terminal(35);
        let hide = PaneFullscreenContext {
            tab_id: Some(3),
            relay_focus_tab_id: Some(3),
            ..live(true, true, true, Some(floating), false)
        };
        let applied = resolve_live_context(floating, hide, RelayTabView::of(&state)).unwrap();
        record_applied_toggle(&mut state, floating, &applied);
        assert_eq!(state.focused_pane, None);
        assert_eq!(state.active_tab, Some(3));

        // Exit on tab 3 (now fullscreen): the tab gate passes on the recorded
        // tab, but the hide cleared the tracked focus, so the exit is refused
        // until a tap on the fullscreen pane records it again.
        let exit = PaneFullscreenContext {
            tab_id: Some(3),
            ..live(true, false, false, None, true)
        };
        let (outcome, calls, _) =
            toggle_against_view(Ok(exit), target, RelayTabView::of(&state)).await;
        assert_eq!(outcome, Err(RELAY_FOCUS_UNKNOWN.to_owned()));
        assert!(calls.is_empty());

        state.focused_pane = Some(target);
        let exit = PaneFullscreenContext {
            relay_focus_tab_id: Some(3),
            ..exit
        };
        let (outcome, calls, _) =
            toggle_against_view(Ok(exit), target, RelayTabView::of(&state)).await;
        let applied = outcome.expect("exit on the relay's recorded tab");
        assert!(applied.tab_fullscreen);
        assert_eq!(calls, vec![(target, applied)]);
    }

    /// The floating hide acts on the relay's ACTIVE tab, so a hide aimed at a
    /// floating pane in another tab is refused with nothing sent — live, and
    /// for a client hint attesting the hide (re-resolved live: a hint cannot
    /// place the target's tab).
    #[tokio::test]
    async fn hide_on_a_floating_pane_in_another_tab_is_refused() {
        let floating = PaneRef::terminal(5);
        let ctx = live(true, true, true, Some(floating), false);
        let elsewhere = RelayTabView {
            focused_pane: Some(PaneRef::terminal(3)),
            active_tab: None,
        };
        let located_elsewhere = PaneFullscreenContext {
            relay_focus_tab_id: Some(1),
            ..ctx
        };
        let (outcome, calls, _) =
            toggle_against_view(Ok(located_elsewhere), floating, elsewhere).await;
        assert_eq!(
            outcome.unwrap_err(),
            "pane 5 is in another tab; switch to it first"
        );
        assert!(calls.is_empty(), "a refusal must send nothing: {calls:?}");

        let hinted_hide = FloatingHint {
            target_is_floating: true,
            floating_visible: true,
            target_is_focused_floating: true,
        };
        let (outcome, calls, asked) = toggle_with(
            Ok(located_elsewhere),
            floating,
            Some(hinted_hide),
            elsewhere,
        )
        .await;
        assert_eq!(
            outcome.unwrap_err(),
            "pane 5 is in another tab; switch to it first"
        );
        assert!(calls.is_empty());
        assert_eq!(asked.len(), 1, "a hinted hide must be re-resolved live");

        // The same hinted hide with the relay on the target's tab applies.
        let (outcome, calls, _) =
            toggle_with(Ok(ctx), floating, Some(hinted_hide), RELAY_ON_TAB_2).await;
        let applied = outcome.expect("hide on the relay's own tab");
        assert!(applied.is_focused_floating);
        assert_eq!(calls.len(), 1);
    }

    /// Target == the relay's tracked focus → the applied hint skips the focus
    /// move for the enter and the fill; a different target, or a tiled target
    /// under a visible floating layer, keeps it.
    #[tokio::test]
    async fn target_already_the_relays_focus_skips_the_refocus() {
        let pane = PaneRef::terminal(11);
        let focused_on = |p: PaneRef| RelayTabView {
            focused_pane: Some(p),
            active_tab: None,
        };
        let on_tab_2 = |ctx: PaneFullscreenContext| PaneFullscreenContext {
            relay_focus_tab_id: Some(2),
            ..ctx
        };

        // Enter.
        let enter = on_tab_2(live(true, false, false, None, false));
        let (outcome, calls, _) = toggle_against_view(Ok(enter), pane, focused_on(pane)).await;
        let applied = outcome.expect("enter");
        assert!(applied.target_is_relay_focus && !applied.tab_fullscreen);
        assert_eq!(calls, vec![(pane, applied)]);

        // Fill: a visible floating pane another floating pane holds focus over.
        let fill = on_tab_2(live(true, true, true, Some(PaneRef::terminal(6)), false));
        let (outcome, _, _) = toggle_against_view(Ok(fill), pane, focused_on(pane)).await;
        let applied = outcome.expect("fill");
        assert!(applied.is_floating && !applied.is_focused_floating);
        assert!(applied.target_is_relay_focus);

        // A different target keeps the focus move.
        let (outcome, _, _) =
            toggle_against_view(Ok(enter), pane, focused_on(PaneRef::terminal(12))).await;
        assert!(!outcome.expect("enter").target_is_relay_focus);

        // A tiled target under a visible floating layer keeps it too.
        let shadowed = on_tab_2(live(true, false, true, None, false));
        let (outcome, _, _) = toggle_against_view(Ok(shadowed), pane, focused_on(pane)).await;
        assert!(!outcome.expect("enter").target_is_relay_focus);

        // And so does a client hint for the same target.
        let tiled = FloatingHint {
            target_is_floating: false,
            floating_visible: false,
            target_is_focused_floating: false,
        };
        let skipped = resolve_client_hint(pane, tiled, focused_on(pane)).unwrap();
        assert!(skipped.hint.target_is_relay_focus);
        assert_eq!(skipped.tab_after, TabAfter::Unchanged);
        let moved = resolve_client_hint(pane, tiled, RelayTabView::default()).unwrap();
        assert!(!moved.hint.target_is_relay_focus);
        assert_eq!(
            moved.tab_after,
            TabAfter::Unknown,
            "a hinted focus move lands on a tab the relay cannot name"
        );
    }

    /// A command whose RPC already gave up (reply receiver closed) is skipped:
    /// nothing is resolved or sent — before the live read, and when the
    /// receiver closes while the live read is running.
    #[tokio::test]
    async fn closed_reply_receiver_sends_nothing() {
        let pane = PaneRef::terminal(4);

        // Closed before the command is handled.
        let concrete = Arc::new(NoBackend::with_context(live(
            true, false, false, None, false,
        )));
        let backend: Arc<dyn MuxBackend> = concrete.clone();
        let mut sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        drop(reply_rx);
        let outcome = toggle_fullscreen_once(
            &mut sender,
            &backend,
            "s",
            pane,
            None,
            RelayTabView::default(),
            Some(&reply_tx),
        )
        .await;
        assert_eq!(outcome.unwrap_err(), abandoned_message(pane));
        assert!(toggles.lock().unwrap().is_empty());
        assert!(
            concrete.seen_relay_focus.lock().unwrap().is_empty(),
            "an abandoned command must not even query the backend"
        );

        // Closed while the live read runs.
        let slow = NoBackend {
            query_delay: Duration::from_millis(300),
            ..NoBackend::with_context(live(true, false, false, None, false))
        };
        let backend: Arc<dyn MuxBackend> = Arc::new(slow);
        let sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut sender = sender;
            toggle_fullscreen_once(
                &mut sender,
                &backend,
                "s",
                pane,
                None,
                RelayTabView::default(),
                Some(&reply_tx),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(reply_rx);
        let outcome = task.await.expect("toggle task");
        assert_eq!(outcome.unwrap_err(), abandoned_message(pane));
        assert!(toggles.lock().unwrap().is_empty());
    }

    /// End to end: an abandoned routed toggle neither sends nor touches the
    /// relay's view; the next live one does both.
    #[tokio::test]
    async fn routed_toggle_with_a_closed_reply_is_skipped() {
        let sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let rig = spawn_rig_with(
            vec![],
            Duration::from_millis(1500),
            false,
            NoBackend::with_context(live(true, false, false, None, false)),
            sender,
        );
        insert_view(&rig, RelayViewState::default());
        let ctrl = rig.control.get("conn-1").unwrap().sender.clone();

        let (gone_tx, gone_rx) = tokio::sync::oneshot::channel();
        drop(gone_rx);
        ctrl.send(RelayControl::ToggleFullscreen {
            pane: PaneRef::terminal(8),
            hint: None,
            reply: Some(gone_tx),
        })
        .unwrap();
        assert_eq!(routed_toggle(&ctrl, PaneRef::terminal(4)).await, Ok(()));
        let sent: Vec<PaneRef> = toggles.lock().unwrap().iter().map(|(p, _)| *p).collect();
        assert_eq!(sent, vec![PaneRef::terminal(4)]);
        assert_eq!(view_of(&rig).focused_pane, Some(PaneRef::terminal(4)));
        assert_torn_down(rig, "after the abandoned toggle").await;
    }

    /// FocusPane records its pane and marks the tracked tab unknown: the focus
    /// move may have switched tabs, and the arm does no layout read.
    #[tokio::test]
    async fn focus_pane_marks_the_tracked_tab_unknown() {
        let rig = spawn_rig(vec![], Duration::from_millis(1500), false);
        insert_view(
            &rig,
            RelayViewState {
                active_tab: Some(2),
                ..RelayViewState::default()
            },
        );
        let ctrl = rig.control.get("conn-1").unwrap().sender.clone();
        ctrl.send(RelayControl::FocusPane(PaneRef::terminal(7)))
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while view_of(&rig).focused_pane.is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "FocusPane not applied"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let state = view_of(&rig);
        assert_eq!(state.focused_pane, Some(PaneRef::terminal(7)));
        assert_eq!(state.active_tab, None);
        assert_torn_down(rig, "after FocusPane").await;
    }

    /// Tab 2: fullscreen, tiled pane 21. Tab 3: not fullscreen, floating layer
    /// visible, tiled pane 31 and the focused floating pane 35. Both tabs
    /// report `active` (the union: some client is on each).
    fn two_tab_layout() -> LayoutSnapshot {
        let tiled = |id: u32| PaneSnapshot {
            id,
            ..PaneSnapshot::default()
        };
        LayoutSnapshot {
            tabs: vec![
                TabSnapshot {
                    tab_id: 2,
                    active: true,
                    fullscreen_active: true,
                    panes: vec![tiled(21)],
                    ..TabSnapshot::default()
                },
                TabSnapshot {
                    tab_id: 3,
                    position: 1,
                    active: true,
                    floating_panes_visible: true,
                    panes: vec![
                        tiled(31),
                        PaneSnapshot {
                            id: 35,
                            is_floating: true,
                            is_focused: true,
                            ..PaneSnapshot::default()
                        },
                    ],
                    ..TabSnapshot::default()
                },
            ],
        }
    }

    fn insert_view(rig: &Rig, state: RelayViewState) {
        rig.view_state.insert(
            "conn-1".into(),
            super::super::ViewStateEntry {
                session: "s".into(),
                state,
            },
        );
    }

    fn view_of(rig: &Rig) -> RelayViewState {
        rig.view_state.get("conn-1").unwrap().state.clone()
    }

    /// Route one hint-less toggle through the relay and wait for its reply.
    async fn routed_toggle(
        ctrl: &mpsc::UnboundedSender<RelayControl>,
        pane: PaneRef,
    ) -> Result<(), String> {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        ctrl.send(RelayControl::ToggleFullscreen {
            pane,
            hint: None,
            reply: Some(reply_tx),
        })
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), reply_rx)
            .await
            .expect("reply within 5s")
            .expect("reply sent")
    }

    /// The ENTER case on a tab that is not the relay's active one still applies:
    /// its FocusPaneByPaneId switches tabs itself, and the relay records the
    /// destination tab.
    #[tokio::test]
    async fn enter_on_another_tab_still_applies() {
        let pane = PaneRef::terminal(11);
        let ctx = PaneFullscreenContext {
            relay_focus_tab_id: Some(1),
            ..live(true, false, false, None, false)
        };
        let view = RelayTabView {
            focused_pane: Some(PaneRef::terminal(3)),
            active_tab: Some(1),
        };
        let (outcome, calls, _) = toggle_applied(Ok(ctx), pane, None, view).await;
        let applied = outcome.expect("applied");
        assert!(!applied.hint.tab_fullscreen && !applied.hint.target_is_relay_focus);
        assert_eq!(applied.tab_after, TabAfter::Known(2));
        assert_eq!(calls.len(), 1);
    }

    /// Tab already fullscreen → applied with `tab_fullscreen`, which the zellij
    /// sender turns into a refocus of the anchor pane plus the active-pane
    /// toggle, and the relay's tracked focus is left alone.
    #[tokio::test]
    async fn tab_fullscreen_resolves_to_the_exit_toggle() {
        let pane = PaneRef::terminal(11);
        let ctx = PaneFullscreenContext {
            relay_focus_tab_id: Some(2),
            ..live(true, false, false, None, true)
        };
        let view = RelayTabView {
            focused_pane: Some(pane),
            active_tab: Some(2),
        };
        let (outcome, calls, _) = toggle_against_view(Ok(ctx), pane, view).await;
        let applied = outcome.expect("applied");
        assert!(applied.tab_fullscreen && !applied.is_floating);
        assert_eq!(calls, vec![(pane, applied)]);
        assert_eq!(toggle_focus_effect(&applied), ToggleFocusEffect::Unchanged);
    }

    /// Tiled pane on a tab that is not fullscreen → the enter sequence (focus
    /// + toggle), and the relay now tracks the pane as focused.
    #[tokio::test]
    async fn tiled_not_fullscreen_resolves_to_the_enter_sequence() {
        let pane = PaneRef::terminal(11);
        let (outcome, calls) =
            toggle_against(Ok(live(true, false, false, None, false)), pane, None).await;
        let applied = outcome.expect("applied");
        assert_eq!(
            applied,
            FullscreenHint {
                is_floating: false,
                floating_visible: false,
                is_focused_floating: false,
                tab_fullscreen: false,
                target_is_relay_focus: false,
            }
        );
        assert_eq!(calls, vec![(pane, applied)]);
        assert_eq!(toggle_focus_effect(&applied), ToggleFocusEffect::Focused);
    }

    /// Hidden floating pane → refused with the card's message; NO action sent.
    #[tokio::test]
    async fn hidden_floating_pane_is_refused_without_any_action() {
        let pane = PaneRef::terminal(27);
        let (outcome, calls) =
            toggle_against(Ok(live(true, true, false, None, false)), pane, None).await;
        assert_eq!(
            outcome.unwrap_err(),
            "pane 27 is a hidden floating pane; fullscreen applies to tiled panes"
        );
        assert!(calls.is_empty(), "a refusal must send nothing: {calls:?}");
    }

    /// Unknown pane → refused; NO action sent.
    #[tokio::test]
    async fn unknown_pane_is_refused_without_any_action() {
        let pane = PaneRef::terminal(20);
        let (outcome, calls) =
            toggle_against(Ok(PaneFullscreenContext::not_found()), pane, None).await;
        assert_eq!(outcome.unwrap_err(), "pane 20 not found");
        assert!(calls.is_empty(), "a refusal must send nothing: {calls:?}");

        let (outcome, _) = toggle_against(
            Ok(PaneFullscreenContext::not_found()),
            PaneRef::plugin(4),
            None,
        )
        .await;
        assert_eq!(outcome.unwrap_err(), "plugin pane 4 not found");
    }

    /// Visible, focused floating pane on the relay's own tab → the hide path;
    /// focus goes back to an untracked tiled pane.
    #[tokio::test]
    async fn visible_focused_floating_resolves_to_the_hide_path() {
        let pane = PaneRef::terminal(5);
        let (outcome, calls) =
            toggle_against(Ok(live(true, true, true, Some(pane), false)), pane, None).await;
        let applied = outcome.expect("applied");
        assert!(applied.is_floating && applied.floating_visible && applied.is_focused_floating);
        assert_eq!(calls.len(), 1);
        assert_eq!(toggle_focus_effect(&applied), ToggleFocusEffect::Cleared);
    }

    /// Visible floating pane that another floating pane holds focus over → the
    /// fill path (unchanged behaviour, not tab-gated).
    #[tokio::test]
    async fn visible_unfocused_floating_resolves_to_the_fill_path() {
        let pane = PaneRef::terminal(5);
        let other = Some(PaneRef::terminal(6));
        let (outcome, calls, _) = toggle_against_view(
            Ok(live(true, true, true, other, false)),
            pane,
            RelayTabView::default(),
        )
        .await;
        let applied = outcome.expect("applied");
        assert!(applied.is_floating && applied.floating_visible && !applied.is_focused_floating);
        assert_eq!(calls.len(), 1);
        assert_eq!(toggle_focus_effect(&applied), ToggleFocusEffect::Focused);
    }

    /// A failed live query no longer degrades to the tiled sequence (which
    /// could move the fullscreen onto the wrong pane): nothing is sent and the
    /// caller gets a generic message, not the backend's error text.
    #[tokio::test]
    async fn failed_live_query_sends_nothing() {
        let pane = PaneRef::terminal(3);
        let (outcome, calls) = toggle_against(Err("socket gone".to_owned()), pane, None).await;
        let message = outcome.unwrap_err();
        assert_eq!(
            message,
            "could not read the live state of pane 3; fullscreen skipped"
        );
        assert!(calls.is_empty());
    }

    /// A client hint skips the live query (the backend is never asked) and is
    /// trusted for the enter / fill paths; a hint attesting a hidden floating
    /// target is refused just like a live one.
    #[tokio::test]
    async fn client_hint_skips_the_query_and_refuses_hidden_floating() {
        let backend: Arc<dyn MuxBackend> = Arc::new(NoBackend::default()); // query ⇒ panic
        let pane = PaneRef::terminal(8);

        let mut sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let hidden = FloatingHint {
            target_is_floating: true,
            floating_visible: false,
            target_is_focused_floating: false,
        };
        let outcome = toggle_fullscreen_once(
            &mut sender,
            &backend,
            "s",
            pane,
            Some(hidden),
            RelayTabView::default(),
            None,
        )
        .await;
        assert_eq!(
            outcome.unwrap_err(),
            "pane 8 is a hidden floating pane; fullscreen applies to tiled panes"
        );
        assert!(toggles.lock().unwrap().is_empty());

        let tiled = FloatingHint {
            target_is_floating: false,
            floating_visible: false,
            target_is_focused_floating: false,
        };
        let applied = toggle_fullscreen_once(
            &mut sender,
            &backend,
            "s",
            pane,
            Some(tiled),
            RelayTabView::default(),
            None,
        )
        .await
        .expect("hinted tiled toggle applies");
        assert!(!applied.hint.tab_fullscreen, "a hint carries no tab state");
        assert_eq!(toggles.lock().unwrap().len(), 1);
    }

    /// End to end through the real `inbound_loop`: a routed toggle on a hidden
    /// floating pane is answered on its reply channel with the refusal, the
    /// sender sees nothing, and the relay stays up.
    #[tokio::test]
    async fn routed_toggle_replies_with_the_refusal_and_keeps_the_relay_up() {
        let sender = FakeSender::plain();
        let toggles = sender.toggles.clone();
        let rig = spawn_rig_with(
            vec![],
            Duration::from_millis(1500),
            false,
            NoBackend::with_context(live(true, true, false, None, false)),
            sender,
        );
        let ctrl = rig.control.get("conn-1").unwrap().sender.clone();

        assert_eq!(
            routed_toggle(&ctrl, PaneRef::terminal(27))
                .await
                .unwrap_err(),
            "pane 27 is a hidden floating pane; fullscreen applies to tiled panes"
        );
        assert!(toggles.lock().unwrap().is_empty());
        assert!(
            !rig.task.is_finished(),
            "a refusal must not tear the relay down"
        );
        // The scripted reader ends after its park; the relay then tears down on
        // its own (reader-exit watch).
        assert_torn_down(rig, "after refusal").await;
    }

    /// End to end: an applied routed toggle replies `Ok` and updates this
    /// relay's tracked focus AND tab from the same resolved toggle.
    #[tokio::test]
    async fn routed_toggle_replies_ok_and_tracks_focus() {
        let rig = spawn_rig_with(
            vec![],
            Duration::from_millis(1500),
            false,
            NoBackend::with_context(live(true, false, false, None, false)),
            FakeSender::plain(),
        );
        insert_view(&rig, RelayViewState::default());
        let ctrl = rig.control.get("conn-1").unwrap().sender.clone();

        assert_eq!(routed_toggle(&ctrl, PaneRef::terminal(4)).await, Ok(()));
        let state = view_of(&rig);
        assert_eq!(state.focused_pane, Some(PaneRef::terminal(4)));
        assert_eq!(
            state.active_tab,
            Some(2),
            "the enter records the target's tab"
        );
        assert_torn_down(rig, "after applied toggle").await;
    }

    // ─── view_only through the real attach path ──────────────────────────────
    //
    // `attach_relay` itself runs: the first frame of a real `Streaming` is the
    // `AttachReq`, and the frames after it are what the relay's inbound loop
    // acts on. Only the backend and its sender are fakes. A read-write
    // credential is used throughout, so the first-frame flag is the only thing
    // that can make the relay read-only.

    /// A request body that yields the given encoded frames, then stays open.
    struct FramesBody(std::collections::VecDeque<bytes::Bytes>);

    impl http_body::Body for FramesBody {
        type Data = bytes::Bytes;
        type Error = tonic::Status;
        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            match self.0.pop_front() {
                Some(data) => std::task::Poll::Ready(Some(Ok(http_body::Frame::data(data)))),
                None => std::task::Poll::Pending,
            }
        }
    }

    /// One length-prefixed, uncompressed gRPC message.
    fn grpc_frame(kind: client_frame::Kind) -> bytes::Bytes {
        use prost::Message;
        let body = ClientFrame { kind: Some(kind) }.encode_to_vec();
        let mut out = vec![0u8];
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(&body);
        bytes::Bytes::from(out)
    }

    /// A receiver that blocks until the test drops its sending half.
    struct ChannelRx(std::sync::mpsc::Receiver<MuxServerMsg>);

    impl MuxReceiver for ChannelRx {
        fn recv(&mut self) -> Option<MuxServerMsg> {
            self.0.recv().ok()
        }
    }

    /// What one view_only attach did, seen from outside the relay.
    struct AttachOutcome {
        /// Every byte sequence that reached the backend sender.
        inputs: Vec<Vec<u8>>,
        /// The attach's `ListSessionClients` row: (read_only, rows, cols).
        listed: (bool, u16, u16),
    }

    /// Attach with `credential_read_only` and an `AttachReq` carrying
    /// `view_only`, then send an input frame and a resize to 30x100.
    async fn attach_then_input_and_resize(
        credential_read_only: bool,
        view_only: bool,
    ) -> AttachOutcome {
        use crate::proto::{AttachReq, Resize};

        let sender = FakeSender::plain();
        let inputs = sender.inputs.clone();
        let (keep_open, rx) = std::sync::mpsc::channel::<MuxServerMsg>();
        let backend = NoBackend::default();
        *backend.attach.0.lock().unwrap() = Some(DualHandle {
            sender: Box::new(sender),
            receiver: Box::new(ChannelRx(rx)),
            session_name: "dev".into(),
            resumed_view: None,
        });
        let backends = crate::multiplexer::BackendSet::single(
            crate::cli::BackendKind::Zellij,
            Arc::new(backend),
        );

        let frames = [
            client_frame::Kind::Attach(AttachReq {
                session: "zellij:dev".into(),
                rows: 24,
                cols: 80,
                view_only,
                ..Default::default()
            }),
            client_frame::Kind::Input(b"ls\n".to_vec()),
            client_frame::Kind::Resize(Resize {
                rows: 30,
                cols: 100,
            }),
        ]
        .into_iter()
        .map(grpc_frame)
        .collect();
        let decoder = tonic_prost::ProstDecoder::<ClientFrame>::new(Default::default());
        let inbound =
            Streaming::<ClientFrame>::new_request(decoder, FramesBody(frames), None, None);

        let clients = crate::client_count::SessionClients::new();
        let control: ControlRegistry = Arc::new(dashmap::DashMap::new());
        let view_state: ViewStateRegistry = Arc::new(dashmap::DashMap::new());
        let _stream = crate::relay::attach_relay(
            inbound,
            credential_read_only,
            Some("tok".into()),
            clients.clone(),
            control,
            view_state,
            backends,
        )
        .await
        .expect("attach_relay opens");

        // Frames are handled in order, so once the resize is visible the input
        // frame before it has been dealt with too.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let listed = loop {
            let rows = clients.rows_for("zellij:dev", Some("tok"));
            if let Some(row) = rows.first()
                && (row.rows, row.cols) == (30, 100)
            {
                break (row.read_only, row.rows, row.cols);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the resize frame was never applied: {rows:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let inputs = inputs.lock().unwrap().clone();
        drop(keep_open);
        AttachOutcome { inputs, listed }
    }

    /// A read-write credential whose first frame says `view_only` is read-only:
    /// input never reaches the sender, the resize (the viewer's own viewport,
    /// applied on the read-only tier too) is, and the attach is listed
    /// read-only.
    #[tokio::test]
    async fn view_only_first_frame_makes_a_read_write_relay_drop_input() {
        let out = attach_then_input_and_resize(false, true).await;
        assert!(
            out.inputs.is_empty(),
            "input reached the sender: {:?}",
            out.inputs
        );
        assert_eq!(out.listed, (true, 30, 100));
    }

    /// The same sequence without the flag: nothing changes, input is delivered.
    #[tokio::test]
    async fn without_view_only_a_read_write_relay_delivers_input() {
        let out = attach_then_input_and_resize(false, false).await;
        assert_eq!(out.inputs, vec![b"ls\n".to_vec()]);
        assert_eq!(out.listed, (false, 30, 100));
    }

    /// A read-only credential stays read-only when the flag is absent.
    #[tokio::test]
    async fn a_read_only_credential_without_view_only_still_drops_input() {
        let out = attach_then_input_and_resize(true, false).await;
        assert!(out.inputs.is_empty());
        assert_eq!(out.listed, (true, 30, 100));
    }

    /// What the routed commands sent to one attach's control sender did.
    struct RoutedOutcome {
        /// `Ok(())` when the toggle was applied; `Err` when the relay dropped it.
        toggle_applied: bool,
        /// The failure the caller saw for the toggle (`Some` only when the
        /// relay answered `Err`).
        toggle_refusal: Option<String>,
        /// Whether a routed `NewPane` / `NewTab` got an answer (not dropped).
        new_pane_applied: bool,
        new_tab_applied: bool,
        /// Toggles and creates that reached the backend sender.
        toggles: usize,
        creates: usize,
        /// Input bytes that reached the backend sender from the stream.
        inputs: Vec<Vec<u8>>,
    }

    /// Attach through the real `attach_relay` with `credential_read_only` and an
    /// `AttachReq` carrying `view_only`, send an `Input` frame on the stream, then
    /// route a `ToggleFullscreen`, a `NewPane` and a `NewTab` in through the
    /// control sender the relay registered for its connection (what the unary
    /// RPCs do).
    async fn attach_then_route(credential_read_only: bool, view_only: bool) -> RoutedOutcome {
        attach_then_route_with(credential_read_only, view_only, false).await
    }

    /// [`attach_then_route`] with a sender that refuses fullscreen and tab
    /// switches (`refuse_controls`) the way the real read-only senders do.
    async fn attach_then_route_with(
        credential_read_only: bool,
        view_only: bool,
        refuse_controls: bool,
    ) -> RoutedOutcome {
        use crate::proto::AttachReq;

        let sender = FakeSender {
            refuse_controls,
            created: Some(CreatedView {
                space_id: "ws".into(),
                tab_id: 1,
                pane: PaneRef::terminal(5),
            }),
            ..FakeSender::plain()
        };
        let inputs = sender.inputs.clone();
        let toggles = sender.toggles.clone();
        let creates = sender.creates.clone();
        let (keep_open, rx) = std::sync::mpsc::channel::<MuxServerMsg>();
        let backend = NoBackend::default();
        *backend.attach.0.lock().unwrap() = Some(DualHandle {
            sender: Box::new(sender),
            receiver: Box::new(ChannelRx(rx)),
            session_name: "dev".into(),
            resumed_view: None,
        });
        let backends = crate::multiplexer::BackendSet::single(
            crate::cli::BackendKind::Zellij,
            Arc::new(backend),
        );
        let frames = [
            client_frame::Kind::Attach(AttachReq {
                session: "zellij:dev".into(),
                rows: 24,
                cols: 80,
                view_only,
                ..Default::default()
            }),
            client_frame::Kind::Input(b"ls\n".to_vec()),
        ]
        .into_iter()
        .map(grpc_frame)
        .collect();
        let decoder = tonic_prost::ProstDecoder::<ClientFrame>::new(Default::default());
        let inbound =
            Streaming::<ClientFrame>::new_request(decoder, FramesBody(frames), None, None);

        let control: ControlRegistry = Arc::new(dashmap::DashMap::new());
        let view_state: ViewStateRegistry = Arc::new(dashmap::DashMap::new());
        let _stream = crate::relay::attach_relay(
            inbound,
            credential_read_only,
            Some("tok".into()),
            crate::client_count::SessionClients::new(),
            control.clone(),
            view_state,
            backends,
        )
        .await
        .expect("attach_relay opens");

        let ctrl = control
            .iter()
            .next()
            .expect("the relay registered its control sender")
            .sender
            .clone();

        let tiled = FloatingHint {
            target_is_floating: false,
            floating_visible: false,
            target_is_focused_floating: false,
        };
        let (reply, toggle_rx) = tokio::sync::oneshot::channel();
        ctrl.send(RelayControl::ToggleFullscreen {
            pane: PaneRef::terminal(4),
            hint: Some(tiled),
            reply: Some(reply),
        })
        .unwrap();
        let (reply, pane_rx) = tokio::sync::oneshot::channel();
        ctrl.send(RelayControl::NewPane {
            floating: false,
            name: None,
            direction: None,
            reply,
        })
        .unwrap();
        let (reply, tab_rx) = tokio::sync::oneshot::channel();
        ctrl.send(RelayControl::NewTab { name: None, reply })
            .unwrap();

        let wait = Duration::from_secs(5);
        let toggle_reply = tokio::time::timeout(wait, toggle_rx).await;
        let toggle_applied = matches!(toggle_reply, Ok(Ok(Ok(()))));
        let toggle_refusal = match toggle_reply {
            Ok(Ok(Err(e))) => Some(e),
            _ => None,
        };
        let new_pane_applied = matches!(tokio::time::timeout(wait, pane_rx).await, Ok(Ok(Ok(_))));
        let new_tab_applied = matches!(tokio::time::timeout(wait, tab_rx).await, Ok(Ok(Ok(_))));
        // The stream's input frame is handled by the same loop; give it time.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let outcome = RoutedOutcome {
            toggle_applied,
            toggle_refusal,
            new_pane_applied,
            new_tab_applied,
            toggles: toggles.lock().unwrap().len(),
            creates: creates.lock().unwrap().len(),
            inputs: inputs.lock().unwrap().clone(),
        };
        drop(keep_open);
        outcome
    }

    /// A read-write credential's view-only attach restricts only its own stream:
    /// routed toggle and creates are applied, the stream's input is dropped.
    #[tokio::test]
    async fn view_only_attach_of_a_read_write_credential_applies_routed_controls() {
        let out = attach_then_route(false, true).await;
        assert!(out.toggle_applied, "routed ToggleFullscreen was dropped");
        assert!(out.new_pane_applied, "routed NewPane was dropped");
        assert!(out.new_tab_applied, "routed NewTab was dropped");
        assert_eq!(out.toggles, 1);
        assert_eq!(out.creates, 2);
        assert!(out.inputs.is_empty(), "input reached the sender");
    }

    /// A view-only attach whose backend sender refuses fullscreen (tmux, rex)
    /// answers the routed toggle with a failure, never a success, and nothing
    /// is recorded as applied.
    #[tokio::test]
    async fn view_only_attach_with_a_refusing_sender_fails_the_routed_toggle() {
        let out = attach_then_route_with(false, true, true).await;
        assert!(!out.toggle_applied, "a refused toggle was reported applied");
        let refusal = out.toggle_refusal.expect("the caller must see a failure");
        assert!(refusal.contains("could not be sent"), "{refusal}");
        assert_eq!(out.toggles, 0, "a refused toggle was recorded as applied");
    }

    /// Without the flag a read-write attach applies routed controls and input.
    #[tokio::test]
    async fn plain_read_write_attach_applies_routed_controls_and_input() {
        let out = attach_then_route(false, false).await;
        assert!(out.toggle_applied && out.new_pane_applied && out.new_tab_applied);
        assert_eq!((out.toggles, out.creates), (1, 2));
        assert_eq!(out.inputs, vec![b"ls\n".to_vec()]);
    }

    /// A read-only credential keeps dropping routed toggle and creates, with and
    /// without `view_only`.
    #[tokio::test]
    async fn read_only_credential_drops_routed_controls_with_and_without_view_only() {
        for view_only in [false, true] {
            let out = attach_then_route(true, view_only).await;
            assert!(
                !out.toggle_applied,
                "toggle applied (view_only={view_only})"
            );
            assert!(
                !out.new_pane_applied,
                "NewPane applied (view_only={view_only})"
            );
            assert!(
                !out.new_tab_applied,
                "NewTab applied (view_only={view_only})"
            );
            assert_eq!((out.toggles, out.creates), (0, 0));
            assert!(out.inputs.is_empty());
        }
    }

    // ── WatchPanes exclusion: the live-attach registry ───────────────────────

    /// An open attach is registered under its connection id with its session
    /// and token; a routed FocusPane republishes its pane; the entry goes when
    /// the attach ends, which closes every follower's watch.
    #[tokio::test]
    async fn an_attach_registers_publishes_its_pane_and_deregisters_on_teardown() {
        use crate::proto::AttachReq;

        let (keep_open, rx) = std::sync::mpsc::channel::<MuxServerMsg>();
        let backend = NoBackend::default();
        *backend.attach.0.lock().unwrap() = Some(DualHandle {
            sender: Box::new(FakeSender::plain()),
            receiver: Box::new(ChannelRx(rx)),
            session_name: "dev".into(),
            resumed_view: None,
        });
        let backends = crate::multiplexer::BackendSet::single(
            crate::cli::BackendKind::Zellij,
            Arc::new(backend),
        );
        let frames = [client_frame::Kind::Attach(AttachReq {
            session: "zellij:dev".into(),
            rows: 24,
            cols: 80,
            ..Default::default()
        })]
        .into_iter()
        .map(grpc_frame)
        .collect();
        let decoder = tonic_prost::ProstDecoder::<ClientFrame>::new(Default::default());
        let inbound =
            Streaming::<ClientFrame>::new_request(decoder, FramesBody(frames), None, None);
        let control: ControlRegistry = Arc::new(dashmap::DashMap::new());
        let _stream = crate::relay::attach_relay(
            inbound,
            false,
            Some("tok-live".into()),
            crate::client_count::SessionClients::new(),
            control.clone(),
            Arc::new(dashmap::DashMap::new()),
            backends,
        )
        .await
        .expect("attach_relay opens");

        let (connection_id, ctrl) = {
            let entry = control.iter().next().expect("the relay registered");
            (entry.key().clone(), entry.sender.clone())
        };
        let live = crate::relay::live_attaches()
            .lookup(&connection_id)
            .expect("the attach is registered for WatchPanes");
        assert_eq!(live.session, "zellij:dev");
        assert_eq!(live.token, Some(crate::auth::TokenIdentity::of("tok-live")));
        let mut pane = live.pane;

        ctrl.send(RelayControl::FocusPane(PaneRef::terminal(7)))
            .unwrap();
        let wait = Duration::from_secs(5);
        tokio::time::timeout(wait, pane.wait_for(|p| *p == Some(PaneRef::terminal(7))))
            .await
            .expect("the focus move is published")
            .expect("the attach is still live");

        // The backend stream ends → the relay tears down → the entry goes.
        drop(keep_open);
        tokio::time::timeout(wait, async { while pane.changed().await.is_ok() {} })
            .await
            .expect("the follower sees the attach end");
        assert!(
            crate::relay::live_attaches()
                .lookup(&connection_id)
                .is_none()
        );
    }
}
