//! actions — send-action-and-await-ack helper (Phase D1).
//!
//! Generalises the C1 query flow into a **mutating action** path.  Mutating ops
//! use the SAME IPC channel as queries: a short-lived cli-client connection that
//! sends `ClientToServerMsg::Action { is_cli_client: true, … }` and reads the
//! server's reply.
//!
//! ## Ack semantics (verified against zellij 0.45.1 `zellij-server/src/route.rs`)
//!
//! `route_thread_main` runs the action with a completion timeout, then — per the
//! tail of `route_action` (route.rs:2065-2124) — sends to the cli-client, in order:
//!   - `LogError { lines }`  when the action produced an error message, then
//!   - `Log { lines }`       carrying any `stdout_message`, then
//!   - `Log { lines }`       carrying the affected **tab id** (tab ops), then
//!   - `Log { lines }`       carrying the affected **pane id** (e.g. a new pane,
//!     format `terminal_<n>` / `plugin_<n>`).
//!
//! Then, *after every* routed client message, the route loop unconditionally
//! sends `ServerToClientMsg::UnblockInputThread` (route.rs:2661).  That message
//! is therefore the reliable **terminator** for "the action finished processing".
//!
//! So the helper drains messages, accumulating `Log` lines as `info` and
//! `LogError` lines as `error`, until it sees `UnblockInputThread` — at which
//! point it returns an [`ActionAck`].  This is robust across every op: ops that
//! emit no Log (the common mutation case) still terminate on UnblockInputThread.
//!
//! **No `AttachClient`.** Like the query path, this connection never attaches:
//! a throwaway attached client joins the first client's active tab and
//! refocuses/resizes it, which unsets an active fullscreen (see
//! `crate::query`). A non-attached CLI client gets the same `Log`/`LogError`
//! replies and the same `UnblockInputThread` terminator as `zellij action …`,
//! and exactly one of them, since no attach precedes the action.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use zellij_utils::data::{Direction, PaneId};
use zellij_utils::input::actions::Action;
use zellij_utils::ipc::{ClientToServerMsg, IpcSenderWithContext, ServerToClientMsg};

/// Maximum number of messages to drain while waiting for the action terminator.
const DRAIN_LIMIT: usize = 500;

/// How long to wait for the action to finish processing before giving up.
const ACK_TIMEOUT: Duration = Duration::from_secs(10);

// ─── Ack type ──────────────────────────────────────────────────────────────────

/// Result of a send-action-and-await-ack round trip.
#[derive(Debug, Clone, Default)]
pub struct ActionAck {
    /// `true` if the action completed without a `LogError`.
    pub ok: bool,
    /// Concatenated `LogError` lines, if any (the surfaced failure message).
    pub error: Option<String>,
    /// Concatenated `Log` lines, if any (stdout / new pane id / tab id).
    pub info: Option<String>,
}

// ─── Public API ────────────────────────────────────────────────────────────────

/// Send a (mutating) [`Action`] to a named session and await its completion ack.
///
/// Opens a short-lived cli-client IPC connection (no `AttachClient`
/// handshake — see the module docs), sends the action with
/// `is_cli_client=true`, then drains messages until the action's
/// `UnblockInputThread` terminator — mapping any `Log`/`LogError` replies into
/// an [`ActionAck`].
///
/// This is **blocking** — call from a `tokio::task::spawn_blocking` context.
pub fn send_action(session: &str, action: Action) -> Result<ActionAck> {
    // Defence in depth (Major G): validate before building a socket path.
    crate::ipc::validate_session_name(session).map_err(|e| anyhow::anyhow!(e))?;
    let socket_path = session_socket_path(session);
    if !socket_path.exists() {
        bail!(
            "session socket {} does not exist — is '{}' running?",
            socket_path.display(),
            session
        );
    }

    let stream = zellij_utils::consts::ipc_connect(&socket_path)
        .with_context(|| format!("ipc_connect failed for {}", socket_path.display()))?;

    let mut sender: IpcSenderWithContext<ClientToServerMsg> = IpcSenderWithContext::new(stream);
    let mut receiver = sender.get_receiver::<ServerToClientMsg>();

    // ── No attach handshake ─────────────────────────────────────────────────
    // This connection is a CLI client, exactly like `zellij action …`
    // (`zellij-client/src/cli_client.rs`): it never sends `AttachClient`. An
    // attached client — even a throwaway one — is added to the first client's
    // active tab (`Screen::add_client` → `Tab::add_client`), which refocuses
    // and resizes that tab: on a tab in fullscreen the attach UNSETS the
    // fullscreen as a side effect (device gate 4, verified live against zellij
    // 0.45.1 through `crate::query`). The server answers a non-attached CLI
    // client's `Action` with `Log`/`LogError` and the `UnblockInputThread`
    // terminator just as it answers the real CLI.
    // ── Send the action ──────────────────────────────────────────────────────
    sender
        .send_client_msg(ClientToServerMsg::Action {
            action,
            terminal_id: None,
            client_id: None,
            is_cli_client: true,
        })
        .context("send_action: failed to send Action")?;

    // ── Drain until the action's UnblockInputThread terminator ───────────────
    // Exactly ONE UnblockInputThread terminates our Action (there is no attach
    // to terminate first). Log/LogError replies for the action arrive *before*
    // it.
    let mut info_lines: Vec<String> = Vec::new();
    let mut error_lines: Vec<String> = Vec::new();

    let deadline = std::time::Instant::now() + ACK_TIMEOUT;
    for i in 0..DRAIN_LIMIT {
        if std::time::Instant::now() > deadline {
            bail!(
                "send_action: timed out after {} messages waiting for action ack",
                i
            );
        }
        let Some((msg, _ctx)) = receiver.recv_server_msg() else {
            bail!("send_action: IPC stream closed before action ack arrived");
        };
        match msg {
            ServerToClientMsg::UnblockInputThread => {
                // The terminator → the action is done.
                let error = if error_lines.is_empty() {
                    None
                } else {
                    Some(error_lines.join("\n"))
                };
                let info = if info_lines.is_empty() {
                    None
                } else {
                    Some(info_lines.join("\n"))
                };
                return Ok(ActionAck {
                    ok: error.is_none(),
                    error,
                    info,
                });
            }
            ServerToClientMsg::Log { lines } => {
                log::trace!("send_action: Log({} lines)", lines.len());
                info_lines.extend(lines);
            }
            ServerToClientMsg::LogError { lines } => {
                log::debug!("send_action: LogError({} lines)", lines.len());
                error_lines.extend(lines);
            }
            ServerToClientMsg::Exit { exit_reason } => {
                bail!("send_action: session exited during action: {exit_reason:?}");
            }
            other => {
                log::trace!("send_action: draining message {i}: {other:?}");
            }
        }
    }
    bail!(
        "send_action: exceeded {} messages without an action ack",
        DRAIN_LIMIT
    )
}

/// Resolve the IPC socket path for a named session.
///
/// Delegates to [`crate::ipc::session_socket_path`] — one canonical implementation.
fn session_socket_path(session_name: &str) -> PathBuf {
    crate::ipc::session_socket_path(session_name)
}

// ─── PaneId mapping ──────────────────────────────────────────────────────────

/// Map a `(pane_id, is_plugin)` pair from a [`crate::proto::PaneTarget`] into the
/// zellij [`PaneId`] enum.
///
/// `is_plugin == false → PaneId::Terminal(id)`, else `PaneId::Plugin(id)`
/// (verified `data.rs:2826`).
pub fn pane_id_from_target(pane_id: u32, is_plugin: bool) -> PaneId {
    if is_plugin {
        PaneId::Plugin(pane_id)
    } else {
        PaneId::Terminal(pane_id)
    }
}

// ─── Typed action helpers (Phase D1: pane ops) ──────────────────────────────────

/// `WriteToPaneId { bytes, pane_id }` — write raw bytes to a specific pane.
pub fn write_to_pane(session: &str, pane: PaneId, bytes: Vec<u8>) -> Result<ActionAck> {
    send_action(
        session,
        Action::WriteToPaneId {
            bytes,
            pane_id: pane,
        },
    )
}

/// The `DumpScreen` action [`dump_screen`] sends: the viewport of `pane` only
/// (no scrollback), without ANSI styling, and no file path, so the server
/// answers with the text as `Log` lines instead of writing a file — what
/// `zellij action dump-screen --pane-id <id>` does without `--path`.
pub fn dump_screen_action(pane: PaneId) -> Action {
    Action::DumpScreen {
        file_path: None,
        include_scrollback: false,
        pane_id: Some(pane),
        ansi: false,
    }
}

/// `DumpScreen` for one pane — its visible text, read over the same
/// non-attached CLI connection as every other action (no client joins the
/// session, so no focus moves and nothing is resized). The text arrives in
/// [`ActionAck::info`]; a `LogError` (an unknown pane) is a failed ack.
pub fn dump_screen(session: &str, pane: PaneId) -> Result<ActionAck> {
    send_action(session, dump_screen_action(pane))
}

/// `FocusPaneByPaneId { pane_id }` — focus a specific pane (allowed for read-only).
pub fn focus_pane(session: &str, pane: PaneId) -> Result<ActionAck> {
    send_action(session, Action::FocusPaneByPaneId { pane_id: pane })
}

/// Close a pane.  Terminal panes → `CloseTerminalPane`, plugin panes →
/// `ClosePluginPane` (both take a raw `u32`).
pub fn close_pane(session: &str, pane: PaneId) -> Result<ActionAck> {
    let action = match pane {
        PaneId::Terminal(id) => Action::CloseTerminalPane { pane_id: id },
        PaneId::Plugin(id) => Action::ClosePluginPane { pane_id: id },
    };
    send_action(session, action)
}

/// `NewPane` / `NewFloatingPane` / `NewTiledPane` — open a new pane.
///
/// The newly-created pane id is returned by the server as a `Log` line
/// (`terminal_<n>` / `plugin_<n>`) and surfaces in [`ActionAck::info`].
///
/// - `floating == true` → `NewFloatingPane` (a richer variant).
/// - otherwise → `NewPane` (focused, tiled in the biggest available space).
///
/// `direction` splits the focused pane to the right or downward for a tiled
/// pane; `None` keeps zellij's automatic placement. The floating path ignores it.
pub fn new_pane(
    session: &str,
    floating: bool,
    pane_name: Option<String>,
    direction: Option<Direction>,
) -> Result<ActionAck> {
    send_action(session, new_pane_action(floating, pane_name, direction))
}

/// Build the `NewPane` / `NewFloatingPane` action for [`new_pane`].
fn new_pane_action(
    floating: bool,
    pane_name: Option<String>,
    direction: Option<Direction>,
) -> Action {
    if floating {
        Action::NewFloatingPane {
            command: None,
            pane_name,
            coordinates: None,
            near_current_pane: false,
            tab_id: None,
            no_focus: false,
        }
    } else {
        Action::NewPane {
            direction,
            pane_name,
            start_suppressed: false,
        }
    }
}

/// Rename a pane.  Terminal panes → `RenameTerminalPane`, plugin panes →
/// `RenamePluginPane` (both take a raw `u32` + `Vec<u8>` name).
pub fn rename_pane(session: &str, pane: PaneId, name: String) -> Result<ActionAck> {
    let name_bytes = name.into_bytes();
    let action = match pane {
        PaneId::Terminal(id) => Action::RenameTerminalPane {
            pane_id: id,
            name: name_bytes,
        },
        PaneId::Plugin(id) => Action::RenamePluginPane {
            pane_id: id,
            name: name_bytes,
        },
    };
    send_action(session, action)
}

/// `ResizeByPaneId { pane_id, resize, direction }` — resize a specific pane.
pub fn resize_pane(
    session: &str,
    pane: PaneId,
    resize: zellij_utils::data::Resize,
    direction: Option<zellij_utils::data::Direction>,
) -> Result<ActionAck> {
    send_action(
        session,
        Action::ResizeByPaneId {
            pane_id: pane,
            resize,
            direction,
        },
    )
}

/// `TogglePaneEmbedOrFloatingByPaneId { pane_id }` — toggle a pane between
/// floating and embedded (tiled).
pub fn toggle_pane_floating(session: &str, pane: PaneId) -> Result<ActionAck> {
    send_action(
        session,
        Action::TogglePaneEmbedOrFloatingByPaneId { pane_id: pane },
    )
}

/// `ToggleFocusNoUiFullscreenByPaneId { pane_id }` — toggle **no-UI**
/// fullscreen for a pane.
///
/// The no-UI variant (zellij ≥ 0.45) expands the pane over the whole display:
/// it hides the tab-bar/status-bar plugin panes as well as the sibling panes
/// and draws the pane without its frame, so a phone-sized grid spends every
/// cell on content. Plain `ToggleFocusFullscreenByPaneId` only covers the
/// viewport between the bars and keeps the frame. Both variants are the same
/// tab-global fullscreen (`TabInfo.is_fullscreen_active` / `PaneInfo.is_fullscreen`
/// report either), and the two toggles interleave: a plain toggle issued while
/// no-UI fullscreen is active switches to plain fullscreen rather than exiting.
///
/// **Per-client caveat.** `TabInfo.is_fullscreen_active` is tab-level, but
/// zellij 0.45.1 computes `PaneInfo.is_fullscreen` PER CLIENT
/// (`is_focused && fullscreen_is_active()`, zellij-server
/// `panes/tiled_panes/mod.rs`): a layout read through another client (this
/// ephemeral CLI path reports the last active client's view) can flag a
/// different pane than the one a given viewer sees fullscreened. This
/// ephemeral path addresses the pane directly (`…ByPaneId`, no refocus), so it
/// toggles exactly the named pane. The relay path instead reads the tab-level
/// flag and, when the tab is already fullscreen, exits by toggling its own
/// client's ACTIVE pane with no focus move (`multiplexer::zellij`'s
/// `fullscreen_actions`) — focusing the named pane first is what moved the
/// fullscreen onto the wrong pane.
pub fn toggle_pane_fullscreen(session: &str, pane: PaneId) -> Result<ActionAck> {
    send_action(
        session,
        Action::ToggleFocusNoUiFullscreenByPaneId { pane_id: pane },
    )
}

// ─── Phase D2: tab ops ──────────────────────────────────────────────────────────

/// `NewTab { tab_name, … }` — open a new tab.
///
/// The new tab id is returned by the server as a `Log` line (affected_tab_id)
/// and surfaces in [`ActionAck::info`].
///
/// A server can answer with a tab id for a tab it never created (zellij 0.46
/// does so for a session no client has attached to yet), so a successful reply
/// is confirmed against the session's tab list before it is returned: see
/// [`confirm_new_tab`].
pub fn new_tab(session: &str, tab_name: Option<String>) -> Result<ActionAck> {
    let ack = send_action(
        session,
        Action::NewTab {
            tiled_layout: None,
            floating_layouts: vec![],
            swap_tiled_layouts: None,
            swap_floating_layouts: None,
            tab_name,
            should_change_focus_to_new_tab: true,
            cwd: None,
            initial_panes: None,
            first_pane_unblock_condition: None,
        },
    )?;
    Ok(confirm_new_tab(
        session,
        ack,
        NEW_TAB_SETTLE,
        NEW_TAB_CONFIRM_INTERVAL,
        || {
            let json = crate::query::query_list_tabs_json(session)?;
            let tabs = crate::query::parse_list_tabs_json(&json)?;
            Ok(tabs.iter().map(|tab| tab.tab_id as u64).collect())
        },
    ))
}

/// How long [`confirm_new_tab`] waits after the ack before its first lookup.
///
/// A zellij 0.46 server that is about to drop the tab (the session has never
/// had a client; once one has attached, tabs are created detached as well)
/// still lists it for a moment: measured at under 25 ms, with a 0x0 display
/// area and no panes. A lookup made straight after the ack therefore sees a
/// tab that is not going to exist. The display area cannot tell the two
/// apart, because a tab that zellij 0.45 does create with no client attached
/// is 0x0 as well; only time can.
const NEW_TAB_SETTLE: Duration = Duration::from_millis(250);

/// How many times [`confirm_new_tab`] looks for the new tab before giving up.
const NEW_TAB_CONFIRM_ATTEMPTS: u32 = 10;

/// Pause between two lookups in [`confirm_new_tab`].
const NEW_TAB_CONFIRM_INTERVAL: Duration = Duration::from_millis(100);

/// The reason returned when the server acked a tab it did not create.
const NEW_TAB_NOT_CREATED: &str = "zellij did not create the tab: this zellij version cannot \
     create a tab in a session that no client has attached to yet. Open the session, then add \
     the tab.";

/// The tab id a `NewTab` ack names: the first line of its `info`.
///
/// A server that created the tab answers with the tab id and then the id of
/// the tab's first pane, one per line (`"1\nterminal_1"`); a server that is
/// not going to create it answers with the tab id alone.
fn acked_tab_id(info: Option<&str>) -> Option<u64> {
    info?.lines().next()?.trim().parse().ok()
}

/// Whether the tab the server acked is among the session's tab ids.
fn tab_is_present(acked_id: u64, tab_ids: &[u64]) -> bool {
    tab_ids.contains(&acked_id)
}

/// Confirm that the tab a successful `NewTab` ack names exists.
///
/// `lookup` returns the session's current tab ids. The first lookup is made
/// `settle` after the ack (see [`NEW_TAB_SETTLE`]); the original ack is
/// returned as soon as a lookup lists the id, which is the first one in the
/// normal case. Otherwise the lookup is repeated `interval` apart, up to
/// [`NEW_TAB_CONFIRM_ATTEMPTS`] in all, and if the id never shows the ack is
/// replaced by a failed one carrying [`NEW_TAB_NOT_CREATED`].
///
/// Confirmation never turns a working `NewTab` into a failure on its own
/// account: an ack that already failed, an ack whose `info` does not start
/// with a tab id, and a lookup that errors all return the original ack
/// unchanged.
fn confirm_new_tab(
    session: &str,
    ack: ActionAck,
    settle: Duration,
    interval: Duration,
    mut lookup: impl FnMut() -> Result<Vec<u64>>,
) -> ActionAck {
    if !ack.ok {
        return ack;
    }
    let Some(acked_id) = acked_tab_id(ack.info.as_deref()) else {
        log::debug!(
            "new_tab: '{session}' ack carries no tab id ({:?}); not confirming",
            ack.info
        );
        return ack;
    };
    for attempt in 0..NEW_TAB_CONFIRM_ATTEMPTS {
        let pause = if attempt == 0 { settle } else { interval };
        if !pause.is_zero() {
            std::thread::sleep(pause);
        }
        match lookup() {
            Ok(tab_ids) if tab_is_present(acked_id, &tab_ids) => return ack,
            Ok(_) => {}
            Err(e) => {
                log::debug!("new_tab: '{session}' tab lookup failed ({e:#}); keeping the ack");
                return ack;
            }
        }
    }
    log::warn!("new_tab: '{session}' acked tab {acked_id} but the session does not list it");
    ActionAck {
        ok: false,
        error: Some(NEW_TAB_NOT_CREATED.to_owned()),
        info: None,
    }
}

/// `CloseTabById { id }` — close a tab by its stable id.
pub fn close_tab(session: &str, tab_id: u64) -> Result<ActionAck> {
    send_action(session, Action::CloseTabById { id: tab_id })
}

/// `GoToTabById { id }` — switch focus to a tab by its stable id.
pub fn go_to_tab(session: &str, tab_id: u64) -> Result<ActionAck> {
    send_action(session, Action::GoToTabById { id: tab_id })
}

/// `RenameTabById { id, name }` — rename a tab by its stable id.
pub fn rename_tab(session: &str, tab_id: u64, name: String) -> Result<ActionAck> {
    send_action(session, Action::RenameTabById { id: tab_id, name })
}

// ─── Phase D2: scroll ──────────────────────────────────────────────────────────

/// Scroll direction for [`scroll_pane`].
#[derive(Debug, Clone, Copy)]
pub enum ScrollDir {
    Up,
    Down,
    ToTop,
    ToBottom,
    PageUp,
    PageDown,
    HalfPageUp,
    HalfPageDown,
}

/// Scroll a specific pane in the given direction (read-only allowed).
pub fn scroll_pane(session: &str, pane: PaneId, dir: ScrollDir) -> Result<ActionAck> {
    let action = match dir {
        ScrollDir::Up => Action::ScrollUpByPaneId { pane_id: pane },
        ScrollDir::Down => Action::ScrollDownByPaneId { pane_id: pane },
        ScrollDir::ToTop => Action::ScrollToTopByPaneId { pane_id: pane },
        ScrollDir::ToBottom => Action::ScrollToBottomByPaneId { pane_id: pane },
        ScrollDir::PageUp => Action::PageScrollUpByPaneId { pane_id: pane },
        ScrollDir::PageDown => Action::PageScrollDownByPaneId { pane_id: pane },
        ScrollDir::HalfPageUp => Action::HalfPageScrollUpByPaneId { pane_id: pane },
        ScrollDir::HalfPageDown => Action::HalfPageScrollDownByPaneId { pane_id: pane },
    };
    send_action(session, action)
}

// ─── Phase D2: session lifecycle ───────────────────────────────────────────────

/// `Action::RenameSession { name }` — rename the running session.
pub fn rename_session(session: &str, new_name: String) -> Result<ActionAck> {
    send_action(session, Action::RenameSession { name: new_name })
}

/// Send `ClientToServerMsg::KillSession` to the named session socket directly.
///
/// This is NOT an `Action` — it is a direct IPC message (mirrors
/// `zellij_utils::sessions::kill_session` but returns a `Result` instead of
/// exiting the process on error).
pub fn kill_session(session: &str) -> Result<()> {
    crate::ipc::validate_session_name(session).map_err(|e| anyhow::anyhow!(e))?;
    let socket_path = session_socket_path(session);
    if !socket_path.exists() {
        bail!(
            "kill_session: socket {} does not exist — is '{}' running?",
            socket_path.display(),
            session
        );
    }
    let stream = zellij_utils::consts::ipc_connect(&socket_path).with_context(|| {
        format!(
            "kill_session: ipc_connect failed for {}",
            socket_path.display()
        )
    })?;
    let mut sender: IpcSenderWithContext<ClientToServerMsg> = IpcSenderWithContext::new(stream);
    sender
        .send_client_msg(ClientToServerMsg::KillSession)
        .context("kill_session: failed to send KillSession")?;
    log::info!("kill_session: sent KillSession to '{session}'");
    Ok(())
}

/// How long to poll for a freshly-created session before giving up. Generous
/// enough to cover a cold first-create just after the server starts.
const CREATE_SESSION_TIMEOUT: Duration = Duration::from_secs(10);

/// Polling interval while waiting for the new session's socket to appear.
const CREATE_SESSION_POLL: Duration = Duration::from_millis(50);

/// Build the zellij argv (everything after the binary path) for creating a
/// detached session: `zellij [--layout <path>] attach --create-background <name>`.
///
/// CRITICAL ordering: `--layout` is a TOP-LEVEL flag and MUST come BEFORE the
/// `attach` subcommand. zellij's `attach` subcommand does not accept `--layout`
/// — placing it after fails arg parsing with "Found argument '--layout' which
/// wasn't expected" (exit 2), the session never starts, and (because stderr is
/// detached to /dev/null) the caller only sees the socket-poll timeout. This is
/// exactly how the dev-rig entrypoint invokes it (`zellij --layout … attach …`).
fn build_create_session_args(name: &str, layout: Option<&str>) -> Vec<String> {
    let mut args = Vec::with_capacity(5);
    if let Some(layout) = layout
        && !layout.is_empty()
    {
        args.push("--layout".to_string());
        args.push(layout.to_string());
    }
    args.push("attach".to_string());
    args.push("--create-background".to_string());
    args.push(name.to_string());
    args
}

/// Spawn a detached zellij session by name using
/// `zellij [--layout <path>] attach --create-background <name>`.
///
/// `--create-background` (not `--create`) is essential: the server runs zellij
/// fully detached — its own session via a `pre_exec` `libc::setsid()` hook, with
/// stdin/stdout/stderr redirected to `/dev/null` and NO controlling terminal.
/// `attach --create` would create the session and then try to ATTACH a client,
/// which needs a TTY; with no terminal that attach phase fails and the session
/// never comes up (the socket never appears → caller times out).
/// `--create-background` creates the detached session without attaching, which
/// is exactly what a server-spawned background session needs (and what the dev
/// rig's entrypoint uses).
///
/// Rather than sleeping a fixed interval (the old D2 behaviour: a hard-coded
/// ~1.2 s), this **polls** for the session's IPC socket to appear (up to
/// [`CREATE_SESSION_TIMEOUT`]) and returns as soon as it is live — typically far
/// faster.  Returns an error if the session never materialises in time.
pub fn create_session(name: &str, layout: Option<String>) -> Result<ActionAck> {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    // Defence in depth (Major G): the name is passed as an argv to the spawned
    // `zellij` binary and used to build the poll socket path — validate first.
    crate::ipc::validate_session_name(name).map_err(|e| anyhow::anyhow!(e))?;

    // Find the zellij binary.
    let zellij_bin = which_zellij()?;

    // Resolve the layout. A client-supplied (already name-validated) layout wins;
    // otherwise default to the bundled BAR-LESS layout so app-created sessions
    // hide zellij's tab-bar/status-bar (the mobile client renders those controls
    // itself). The default is a server-authored file at a fixed, server-controlled
    // path — not client input — so passing its absolute path to `--layout` is safe
    // (it is exempt from the client-layout name allowlist in grpc::session_ops).
    // If materialising it fails, fall back to zellij's own default rather than
    // failing the whole create.
    let resolved_layout: Option<String> = match layout {
        Some(l) if !l.is_empty() => Some(l),
        _ => match crate::config::ensure_default_session_layout() {
            Ok(p) => Some(p.to_string_lossy().into_owned()),
            Err(e) => {
                log::warn!(
                    "create_session: bar-less default layout unavailable ({e}); \
                     using zellij's built-in default (bars will be shown)"
                );
                None
            }
        },
    };

    let mut cmd = Command::new(&zellij_bin);
    cmd.args(build_create_session_args(name, resolved_layout.as_deref()));
    // Detach stdin/stdout/stderr so the process doesn't inherit ours.
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    // Reap strategy (review Major E — zombie accumulation): perform a
    // **double-fork** in the pre-exec hook.  The `Command` we spawn is an
    // intermediate child that immediately forks again; the grandchild calls
    // `setsid()` + `exec`s zellij, and the intermediate child `_exit(0)`s right
    // away.  Because the server `wait()`s the intermediate child below, the
    // intermediate is reaped immediately and zellij — now reparented to init —
    // is never owned by the server, so no `<defunct>` can accumulate.
    //
    // SAFETY: the pre_exec hook runs in the freshly-forked child between fork()
    // and exec(); only async-signal-safe syscalls (fork/setsid/_exit) are used.
    unsafe {
        cmd.pre_exec(|| {
            // First fork: detach zellij from the intermediate child.
            match libc::fork() {
                -1 => Err(std::io::Error::last_os_error()),
                0 => {
                    // Grandchild: become a session leader, then fall through to
                    // exec(zellij).  Check setsid()'s return (minor fix).
                    if libc::setsid() == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                }
                _ => {
                    // Intermediate child: exit immediately so the grandchild is
                    // reparented to init.  _exit (not exit) — no atexit/flush in
                    // a post-fork child.
                    libc::_exit(0);
                }
            }
        });
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("create_session: failed to spawn '{}'", zellij_bin.display()))?;

    // Reap the intermediate child right away (it _exit(0)s after the second
    // fork).  This prevents the intermediate from lingering as a zombie; the
    // grandchild (zellij) is owned by init, not us.
    match child.wait() {
        Ok(status) => log::debug!("create_session: intermediate child reaped ({status})"),
        Err(e) => log::warn!("create_session: failed to reap intermediate child: {e}"),
    }

    log::info!(
        "create_session: spawned '{name}' via {}",
        zellij_bin.display()
    );

    // ── Poll for the session to become live ──────────────────────────────────
    // zellij registers an IPC socket under ZELLIJ_SOCK_DIR once the session is
    // up: named after the session (0.45) or after a generated id recorded in
    // the session index (0.46).  The id does not exist before the session
    // starts, so the path is resolved on every iteration.  We poll on that
    // path (cheap, no IPC) until it appears or the timeout elapses — returning
    // as soon as the session is live instead of a fixed 1.2 s sleep.
    let deadline = std::time::Instant::now() + CREATE_SESSION_TIMEOUT;
    loop {
        let socket_path = session_socket_path(name);
        if socket_path.exists() {
            log::info!(
                "create_session: '{name}' live after {:?}",
                CREATE_SESSION_TIMEOUT
                    .checked_sub(deadline.saturating_duration_since(std::time::Instant::now()))
                    .unwrap_or_default()
            );
            return Ok(ActionAck {
                ok: true,
                error: None,
                info: Some(name.to_owned()),
            });
        }
        if std::time::Instant::now() >= deadline {
            bail!(
                "create_session: '{name}' did not appear within {:?} (socket {} never showed up)",
                CREATE_SESSION_TIMEOUT,
                socket_path.display()
            );
        }
        std::thread::sleep(CREATE_SESSION_POLL);
    }
}

/// Locate the `zellij` binary.
///
/// Resolution order: PATH (via `which`), then a `~/bin/zellij` fallback for
/// setups where `~/bin` isn't on a non-login `PATH`.  PATH-first avoids a
/// hardcoded install location while still finding the dev host install (which IS
/// on the login PATH at `~/bin/zellij`).
pub fn which_zellij() -> Result<std::path::PathBuf> {
    // Prefer whatever the environment's PATH resolves to.
    if let Ok(p) = which::which("zellij") {
        return Ok(p);
    }
    // Fall back to ~/bin/zellij (the dev host install location) if PATH didn't have it.
    if let Some(home) = std::env::var_os("HOME") {
        let p = std::path::PathBuf::from(home).join("bin").join("zellij");
        if p.exists() {
            return Ok(p);
        }
    }
    bail!("could not find zellij binary on PATH or in ~/bin")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tab_ack(info: &str) -> ActionAck {
        ActionAck {
            ok: true,
            error: None,
            info: Some(info.to_owned()),
        }
    }

    #[test]
    fn new_pane_action_maps_the_split_direction() {
        for want in [None, Some(Direction::Right), Some(Direction::Down)] {
            match new_pane_action(false, Some("p".to_owned()), want) {
                Action::NewPane {
                    direction,
                    pane_name,
                    start_suppressed,
                } => {
                    assert_eq!(direction, want);
                    assert_eq!(pane_name.as_deref(), Some("p"));
                    assert!(!start_suppressed);
                }
                other => panic!("expected NewPane, got {other:?}"),
            }
        }
    }

    #[test]
    fn dump_screen_reads_one_pane_viewport_as_plain_text_without_a_file() {
        for pane in [PaneId::Terminal(7), PaneId::Plugin(2)] {
            match dump_screen_action(pane) {
                Action::DumpScreen {
                    file_path,
                    include_scrollback,
                    pane_id,
                    ansi,
                } => {
                    assert_eq!(file_path, None, "the text must come back as Log lines");
                    assert!(!include_scrollback, "the viewport only");
                    assert_eq!(pane_id, Some(pane), "the named pane, never the focused one");
                    assert!(!ansi, "plain text");
                }
                other => panic!("expected DumpScreen, got {other:?}"),
            }
        }
    }

    #[test]
    fn floating_new_pane_ignores_the_direction() {
        assert!(matches!(
            new_pane_action(true, None, Some(Direction::Right)),
            Action::NewFloatingPane { .. }
        ));
    }

    #[test]
    fn tab_presence_is_decided_by_id() {
        assert!(tab_is_present(1, &[0, 1]));
        assert!(!tab_is_present(2, &[0, 1]));
        assert!(!tab_is_present(0, &[]));
    }

    /// The normal case: the tab is there on the first lookup, which is the
    /// only one made.
    #[test]
    fn new_tab_present_on_the_first_lookup_is_confirmed() {
        let mut lookups = 0;
        let ack = confirm_new_tab("s", tab_ack("1"), Duration::ZERO, Duration::ZERO, || {
            lookups += 1;
            Ok(vec![0, 1])
        });
        assert!(ack.ok);
        assert_eq!(ack.info.as_deref(), Some("1"));
        assert_eq!(lookups, 1);
    }

    /// The reply of a server that created the tab: the tab id, then the id of
    /// the tab's first pane. The whole `info` is passed through untouched.
    #[test]
    fn new_tab_ack_naming_the_tab_and_its_first_pane_is_confirmed() {
        assert_eq!(acked_tab_id(Some("1\nterminal_1")), Some(1));
        assert_eq!(acked_tab_id(Some(" 7 \n")), Some(7));
        assert_eq!(acked_tab_id(Some("terminal_1")), None);
        assert_eq!(acked_tab_id(Some("")), None);
        assert_eq!(acked_tab_id(None), None);
        let mut lookups = 0;
        let ack = confirm_new_tab(
            "s",
            tab_ack("1\nterminal_1"),
            Duration::ZERO,
            Duration::ZERO,
            || {
                lookups += 1;
                Ok(vec![0, 1])
            },
        );
        assert!(ack.ok);
        assert_eq!(ack.info.as_deref(), Some("1\nterminal_1"));
        assert_eq!(lookups, 1);
    }

    #[test]
    fn new_tab_appearing_on_the_third_lookup_is_confirmed() {
        let mut lookups = 0;
        let ack = confirm_new_tab("s", tab_ack("1\n"), Duration::ZERO, Duration::ZERO, || {
            lookups += 1;
            Ok(if lookups < 3 { vec![0] } else { vec![0, 1] })
        });
        assert!(ack.ok);
        assert_eq!(lookups, 3);
    }

    #[test]
    fn new_tab_that_never_appears_fails_the_ack() {
        let mut lookups = 0;
        let ack = confirm_new_tab("s", tab_ack("1"), Duration::ZERO, Duration::ZERO, || {
            lookups += 1;
            Ok(vec![0])
        });
        assert!(!ack.ok);
        assert_eq!(
            ack.error.as_deref(),
            Some(
                "zellij did not create the tab: this zellij version cannot create a tab in a \
                 session that no client has attached to yet. Open the session, then add the tab."
            )
        );
        assert_eq!(ack.info, None);
        assert_eq!(lookups, 10);
    }

    #[test]
    fn new_tab_lookup_error_keeps_the_original_ack() {
        let mut lookups = 0;
        let ack = confirm_new_tab("s", tab_ack("1"), Duration::ZERO, Duration::ZERO, || {
            lookups += 1;
            bail!("query failed")
        });
        assert!(ack.ok);
        assert_eq!(ack.info.as_deref(), Some("1"));
        assert_eq!(lookups, 1);
    }

    /// A lookup that errors keeps the ack even after earlier lookups did not
    /// list the tab: a query failure is never turned into a NewTab failure.
    #[test]
    fn new_tab_lookup_error_after_misses_keeps_the_original_ack() {
        let mut lookups = 0;
        let ack = confirm_new_tab("s", tab_ack("1"), Duration::ZERO, Duration::ZERO, || {
            lookups += 1;
            if lookups < 3 {
                Ok(vec![0])
            } else {
                bail!("query failed")
            }
        });
        assert!(ack.ok);
        assert_eq!(ack.info.as_deref(), Some("1"));
        assert_eq!(lookups, 3);
    }

    #[test]
    fn new_tab_ack_without_a_tab_id_is_returned_without_a_lookup() {
        let mut lookups = 0;
        let mut lookup = || {
            lookups += 1;
            Ok(vec![0])
        };
        let ack = confirm_new_tab(
            "s",
            tab_ack("not an id"),
            Duration::ZERO,
            Duration::ZERO,
            &mut lookup,
        );
        assert!(ack.ok);
        assert_eq!(ack.info.as_deref(), Some("not an id"));
        let failed = ActionAck {
            ok: false,
            error: Some("refused".to_owned()),
            info: None,
        };
        let ack = confirm_new_tab("s", failed, Duration::ZERO, Duration::ZERO, &mut lookup);
        assert_eq!(ack.error.as_deref(), Some("refused"));
        assert_eq!(lookups, 0);
    }

    /// Regression guard: `--layout` MUST precede the `attach` subcommand, else
    /// zellij rejects it ("unexpected argument") and the session never starts.
    #[test]
    fn create_session_args_put_layout_before_attach() {
        let args = build_create_session_args("sess", Some("/abs/barless.kdl"));
        assert_eq!(
            args,
            vec![
                "--layout",
                "/abs/barless.kdl",
                "attach",
                "--create-background",
                "sess"
            ]
        );
        let layout_idx = args.iter().position(|a| a == "--layout").unwrap();
        let attach_idx = args.iter().position(|a| a == "attach").unwrap();
        assert!(
            layout_idx < attach_idx,
            "--layout must come before the attach subcommand"
        );
    }

    /// No layout → no `--layout` flag; just `attach --create-background <name>`.
    #[test]
    fn create_session_args_without_layout_omit_flag() {
        assert_eq!(
            build_create_session_args("sess", None),
            vec!["attach", "--create-background", "sess"]
        );
        assert_eq!(
            build_create_session_args("sess", Some("")),
            vec!["attach", "--create-background", "sess"]
        );
    }
}
