//! Auth and token-management RPC implementations.

use tonic::{Request, Response, Status};
use zellij_utils::web_authentication_tokens::create_session_token;

use crate::proto::{
    ActionAck as ProtoAck, CreateTokenReq, Empty, LoginRequest, LoginResponse, RevokeTokenReq,
    TokenInfo, TokenList, VersionInfo,
};

use super::MuxrService;
use super::SERVER_VERSION;
use super::helpers::{self, reject_if_read_only};

/// Failure modes of the blocking `Login` work, kept distinct so the RPC can
/// return a specific message for an expired pairing token versus a generic
/// "invalid auth token" for everything else (no internal detail leaked).
enum LoginErr {
    /// The auth token carried an opt-in muxr-side expiry that has passed.
    Expired,
    /// The token was rejected by the zellij token DB (or a DB error occurred).
    Invalid(anyhow::Error),
}

impl MuxrService {
    /// Whether a registered push target could ever be notified: the outbound
    /// notifier consumes the internal event bus, which `bin/muxrd.rs` creates
    /// only when an event kernel feeds it (herdr, or tmux with its watcher
    /// on). Without a bus a registration would never be pushed to, so the
    /// capability and `RegisterPushTarget` both refuse.
    pub(super) fn push_deliverable(&self) -> bool {
        self.event_bus.is_some()
    }

    // ── GetVersion ──────────────────────────────────────────────────────────

    pub(super) async fn get_version_impl(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<VersionInfo>, Status> {
        // Phase 3: report a per-backend version for EVERY backend this server
        // drives, plus the set of available backends. No session is needed — the
        // versions come straight off each backend (`backend_version()`):
        //   - zellij → the installed zellij binary's version, falling back to
        //     the linked crate version when no probe read one,
        //   - herdr  → `herdr-wire-v<N>` (the wire-protocol compat marker, which
        //     is the meaningful version between muxrd and a running herdr).
        // `zellij_version` is kept as a back-compat scalar = the zellij backend's
        // version if present, else "" (older clients read only this field).
        let mut backend_versions: Vec<crate::proto::BackendVersion> = Vec::new();
        let mut available_backends: Vec<i32> = Vec::new();
        let mut zellij_version = String::new();

        for (kind, backend) in self.backends.iter() {
            let proto_kind = helpers::proto_backend(kind);
            let version = backend.backend_version();
            if kind == crate::cli::BackendKind::Zellij {
                zellij_version = version.clone();
            }
            available_backends.push(proto_kind as i32);
            backend_versions.push(crate::proto::BackendVersion {
                backend: proto_kind as i32,
                version,
            });
        }

        let mut capabilities = vec!["mouse-input".to_owned()];
        // Additive capability flag — advertised only when push can ACTUALLY
        // deliver: a relay URL is configured (`config::EffectiveConfig::
        // notify_relay_url`) AND push is deliverable (see
        // [`MuxrService::push_deliverable`]).
        let push_available = self.notify_relay_url.is_some() && self.push_deliverable();
        if push_available {
            capabilities.push("push-notifications".to_owned());
        }
        // Additive capability flag — some served backend reports agents, so
        // ListAgents can return entries and PaneMsg.agent / SessionInfo.agents
        // may be set. A zellij-only server never advertises it.
        if self.backends.iter().any(|(_, b)| b.supports_agents()) {
            capabilities.push("agents".to_owned());
        }
        // Additive capability flag — a NewPane direction is honoured. Only when
        // EVERY enabled backend does: an idle multi-backend server must not
        // promise a split that one of its backends would ignore.
        if !self.backends.is_empty()
            && self
                .backends
                .iter()
                .all(|(_, b)| b.supports_split_direction())
        {
            capabilities.push("split-direction".to_owned());
        }
        // Additive capability flag — WatchAgents delivers live changes, which
        // needs the internal event bus (an event kernel feeds it). Without
        // one the stream only sends its snapshot and ends, so clients poll.
        if self.event_bus.is_some() {
            capabilities.push("agents-stream".to_owned());
        }
        // Additive capability flag — GetPaneText reads text on at least one
        // served backend; on the others it answers ok:false `unsupported:`.
        if self.backends.iter().any(|(_, b)| b.supports_pane_text()) {
            capabilities.push("pane-text".to_owned());
        }
        // Additive capability flag — agents carry `state_since_unix_s`; the
        // same condition as "agents".
        if self.backends.iter().any(|(_, b)| b.supports_agents()) {
            capabilities.push("agent-state-since".to_owned());
        }
        // Additive capability flag — ListSessionClients is always served.
        capabilities.push("session-clients".to_owned());
        // Additive capability flag — AttachReq.view_only is honoured. Always on.
        capabilities.push("attach-view-only".to_owned());
        // Additive capability flag — WatchPanes is served by at least one
        // served backend; on the others it answers UNIMPLEMENTED.
        if self.backends.iter().any(|(_, b)| b.supports_pane_streams()) {
            capabilities.push("pane-streams".to_owned());
        }
        // Additive capability flag — host monitoring is on. Read at call time:
        // the control socket can flip it while the server runs.
        if self.monitor.as_ref().is_some_and(|m| m.is_enabled()) {
            capabilities.push("host-vitals".to_owned());
            // Rides on host-vitals: the STOP..USR2 signal values are served by the
            // same SignalProcess RPC, so an older daemon's INVALID_ARGUMENT for them
            // is the reason a client gates on this flag.
            capabilities.push("signals-extended".to_owned());
        }

        let info = VersionInfo {
            server_version: SERVER_VERSION.to_owned(),
            zellij_version,
            backends: backend_versions,
            available_backends,
            capabilities,
            // Empty (proto3 default) unless push is actually available — clients
            // treat an empty field as "server does not support push".
            notification_relay_url: if push_available {
                self.notify_relay_url.clone().unwrap_or_default()
            } else {
                String::new()
            },
            // Empty unless the daily check found a release newer than this
            // binary; the comparison is already done in `update`.
            latest_version: self.update.latest().unwrap_or_default(),
        };
        log::debug!(
            "GetVersion → server={} zellij={:?} backends={} available={:?} notify={}",
            info.server_version,
            info.zellij_version,
            info.backends.len(),
            info.available_backends,
            !info.notification_relay_url.is_empty(),
        );
        Ok(Response::new(info))
    }

    // ── Login ───────────────────────────────────────────────────────────────

    pub(super) async fn login_impl(
        &self,
        request: Request<LoginRequest>,
    ) -> Result<Response<LoginResponse>, Status> {
        let req = request.into_inner();
        log::info!("Login attempt (remember_me={})", req.remember_me);

        // `create_session_token` (and the read-only check below) are disk-backed
        // token-DB + hashing operations. `Login` is a PUBLIC, unauthenticated RPC,
        // so running them directly on the async runtime would let an unauthenticated
        // flood of Login requests stall runtime workers (and every live terminal
        // stream). Offload to a blocking pool, mirroring create_token_impl.
        let auth_token = req.auth_token;
        let remember_me = req.remember_me;
        let outcome = tokio::task::spawn_blocking(move || {
            // Opt-in muxr-side expiry (see token_expiry): a time-boxed pairing
            // token is refused once its deadline passes, before a session is
            // minted. Tokens with no recorded expiry are long-lived (unaffected).
            if crate::token_expiry::is_expired(&auth_token) {
                return Err(LoginErr::Expired);
            }
            let session_token = create_session_token(&auth_token, remember_me)
                .map_err(|e| LoginErr::Invalid(e.into()))?;
            // Surface the read-only scope so the client can disable mutating
            // controls up-front. Enforcement stays server-side (fail-closed in the
            // auth layer); this is advisory, but default to read-only on error so a
            // client never believes it has write access it lacks.
            let is_read_only =
                zellij_utils::web_authentication_tokens::is_session_token_read_only(&session_token)
                    .unwrap_or(true);
            Ok((session_token, is_read_only))
        })
        .await
        .map_err(|e| Status::internal(format!("Login task panicked: {e}")))?;

        let (session_token, is_read_only) = match outcome {
            Ok(v) => v,
            Err(LoginErr::Expired) => {
                log::info!("Login rejected: pairing token expired");
                return Err(Status::unauthenticated(
                    "pairing token expired — request a fresh pairing QR",
                ));
            }
            Err(LoginErr::Invalid(e)) => {
                // Log the detailed cause server-side, but return a generic message
                // so an unauthenticated caller learns nothing about internal state.
                log::info!("Login rejected: {e:#}");
                return Err(Status::unauthenticated("invalid auth token"));
            }
        };

        log::info!("Login succeeded — issued session token (read_only={is_read_only})");
        Ok(Response::new(LoginResponse {
            session_token,
            is_read_only,
        }))
    }

    // ── Token management (Phase F) ────────────────────────────────────────────
    //
    // Thin wrappers over the same `web_authentication_tokens` ops the CLI uses,
    // against zellij's shared tokens.db.  All three are ADMIN-gated: a read-only
    // session token is rejected (`reject_if_read_only`) so observers cannot mint
    // or revoke credentials.  The token DB is shared with real zellij — these
    // operate on the same tokens the `zellij web`/`muxrd` CLI manage.

    /// Create a new auth token. MUTATING (read-only rejected).  The secret is
    /// returned ONCE in `TokenInfo.token`.
    pub(super) async fn create_token_impl(
        &self,
        request: Request<CreateTokenReq>,
    ) -> Result<Response<TokenInfo>, Status> {
        reject_if_read_only(&request, "CreateToken")?;
        let req = request.into_inner();
        // An empty name lets zellij auto-generate one (CLI parity: Option<String>).
        let name = {
            let n = req.name.trim();
            if n.is_empty() {
                None
            } else {
                Some(n.to_owned())
            }
        };
        let read_only = req.read_only;
        log::info!("CreateToken: name={name:?} read_only={read_only}");

        let (token, actual_name) = tokio::task::spawn_blocking(move || {
            zellij_utils::web_authentication_tokens::create_token(name, read_only)
        })
        .await
        .map_err(|e| Status::internal(format!("CreateToken task panicked: {e}")))?
        .map_err(|e| {
            log::warn!("CreateToken: failed: {e:#}");
            Status::internal(format!("create token failed: {e:#}"))
        })?;

        Ok(Response::new(TokenInfo {
            name: actual_name,
            token, // secret — returned only here, never on ListTokens
            read_only,
            created_at: String::new(), // not surfaced by create_token; fetch via ListTokens
        }))
    }

    /// List existing auth tokens (metadata only — never the secret).
    /// Read-only rejected (token names are sensitive).
    pub(super) async fn list_tokens_impl(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<TokenList>, Status> {
        reject_if_read_only(&request, "ListTokens")?;

        let tokens =
            tokio::task::spawn_blocking(zellij_utils::web_authentication_tokens::list_tokens)
                .await
                .map_err(|e| Status::internal(format!("ListTokens task panicked: {e}")))?
                .map_err(|e| {
                    log::warn!("ListTokens: failed: {e:#}");
                    Status::internal(format!("list tokens failed: {e:#}"))
                })?;

        let proto_tokens: Vec<TokenInfo> = tokens
            .into_iter()
            .map(|t| TokenInfo {
                name: t.name,
                token: String::new(), // never expose existing secrets
                read_only: t.read_only,
                created_at: t.created_at,
            })
            .collect();

        log::info!("ListTokens: returning {} token(s)", proto_tokens.len());
        Ok(Response::new(TokenList {
            tokens: proto_tokens,
        }))
    }

    /// Revoke an auth token by name. MUTATING (read-only rejected).
    pub(super) async fn revoke_token_impl(
        &self,
        request: Request<RevokeTokenReq>,
    ) -> Result<Response<ProtoAck>, Status> {
        reject_if_read_only(&request, "RevokeToken")?;
        let req = request.into_inner();
        if req.name.trim().is_empty() {
            return Err(Status::invalid_argument(
                "RevokeToken: name must not be empty",
            ));
        }
        let name = req.name.clone();
        log::info!("RevokeToken: name='{name}'");

        let removed = tokio::task::spawn_blocking(move || {
            zellij_utils::web_authentication_tokens::revoke_token(&name)
        })
        .await
        .map_err(|e| Status::internal(format!("RevokeToken task panicked: {e}")))?
        .map_err(|e| {
            log::warn!("RevokeToken: failed: {e:#}");
            Status::internal(format!("revoke token failed: {e:#}"))
        })?;

        Ok(Response::new(ProtoAck {
            ok: removed,
            error: if removed {
                String::new()
            } else {
                format!(
                    "token '{}' not found (already revoked or never existed)",
                    req.name
                )
            },
            info: String::new(),
        }))
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::BackendKind;
    use crate::multiplexer::{BackendSet, ZellijBackend};
    use std::sync::Arc;

    /// A [`BackendSet`] containing a herdr entry. `get_version_impl` merely
    /// probes the set's keys and calls `backend_version()`, so a
    /// trivially-constructable backend (here `ZellijBackend`) registered under
    /// the `Herdr` kind is a faithful stand-in for "herdr detected" without
    /// standing up a real herdr relay.
    fn backends_with_herdr() -> BackendSet {
        BackendSet::new(vec![
            (BackendKind::Zellij, Arc::new(ZellijBackend) as _),
            (BackendKind::Herdr, Arc::new(ZellijBackend) as _),
        ])
    }

    /// A tmux-only [`BackendSet`]: an agents-reporting stand-in under the
    /// `Tmux` kind (the real backend needs a tmux binary).
    fn backends_tmux_only() -> BackendSet {
        BackendSet::single(
            BackendKind::Tmux,
            Arc::new(crate::grpc::agent_ops::tests::AgentsBackend::default()),
        )
    }

    /// The bus `bin/muxrd.rs` creates when an event kernel feeds it.
    fn bus() -> Option<crate::multiplexer::events::EventBus> {
        Some(tokio::sync::broadcast::channel(4).0)
    }

    const RELAY: &str = "https://noti.muxr.app";

    async fn version(service: &MuxrService) -> VersionInfo {
        service
            .get_version_impl(Request::new(Empty {}))
            .await
            .expect("GetVersion must not error")
            .into_inner()
    }

    fn has(info: &VersionInfo, capability: &str) -> bool {
        info.capabilities.iter().any(|c| c == capability)
    }

    /// `split-direction` is advertised only when every enabled backend honours
    /// the direction; one backend that ignores it (or an empty set) hides it.
    #[tokio::test]
    async fn split_direction_is_advertised_only_when_every_backend_honours_it() {
        use crate::grpc::helpers::create_test_support::RecordingCreates;

        let honours = || Arc::new(RecordingCreates::honouring_split_direction()) as _;
        let ignores = || Arc::new(RecordingCreates::default()) as _;

        let all = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Zellij, honours()),
            (BackendKind::Herdr, honours()),
        ]));
        assert!(has(&version(&all).await, "split-direction"));

        let mixed = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Zellij, honours()),
            (BackendKind::Herdr, ignores()),
        ]));
        let info = version(&mixed).await;
        assert!(!has(&info, "split-direction"), "{:?}", info.capabilities);

        let none =
            MuxrService::with_backends(BackendSet::new(vec![(BackendKind::Tmux, ignores())]));
        assert!(!has(&version(&none).await, "split-direction"));
    }

    /// No relay configured (the default) → neither the `"push-notifications"`
    /// capability nor a non-empty `notification_relay_url` is advertised, even
    /// with a bus.
    #[tokio::test]
    async fn get_version_without_relay_has_no_push_capability() {
        let service = MuxrService::with_backends(backends_with_herdr()).with_event_bus(bus());

        let info = version(&service).await;

        assert!(
            !has(&info, "push-notifications"),
            "capabilities should not include push-notifications: {:?}",
            info.capabilities
        );
        assert_eq!(
            info.notification_relay_url, "",
            "notification_relay_url should be empty (proto3 default) when unset"
        );
    }

    /// herdr-only: a relay URL and herdr's bus → both the capability and the
    /// field are populated.
    #[tokio::test]
    async fn get_version_with_relay_and_herdr_advertises_push_capability_and_url() {
        let service = MuxrService::with_backends(backends_with_herdr())
            .with_event_bus(bus())
            .with_notify_relay_url(Some(RELAY.to_owned()));

        let info = version(&service).await;

        assert!(
            has(&info, "push-notifications"),
            "capabilities should include push-notifications: {:?}",
            info.capabilities
        );
        assert_eq!(info.notification_relay_url, RELAY);
    }

    /// tmux-only with the watcher on (a bus) and a relay URL → push, agents
    /// and the live agent stream are all advertised.
    #[tokio::test]
    async fn tmux_only_with_watcher_and_relay_advertises_push_agents_and_stream() {
        let service = MuxrService::with_backends(backends_tmux_only())
            .with_event_bus(bus())
            .with_notify_relay_url(Some(RELAY.to_owned()));

        let info = version(&service).await;

        for capability in ["push-notifications", "agents", "agents-stream"] {
            assert!(
                has(&info, capability),
                "{capability} missing: {:?}",
                info.capabilities
            );
        }
        assert_eq!(info.notification_relay_url, RELAY);
    }

    /// tmux-only with the watcher off (`MUXRD_TMUX_WATCH_MAX=0`: no bus) → no
    /// push and no live stream, even with a relay URL; `ListAgents` still
    /// answers, so `agents` stays.
    #[tokio::test]
    async fn tmux_only_without_watcher_advertises_neither_stream_nor_push() {
        let service = MuxrService::with_backends(backends_tmux_only())
            .with_notify_relay_url(Some(RELAY.to_owned()));

        let info = version(&service).await;

        assert!(!has(&info, "push-notifications"), "{:?}", info.capabilities);
        assert!(!has(&info, "agents-stream"), "{:?}", info.capabilities);
        assert!(has(&info, "agents"), "{:?}", info.capabilities);
        assert_eq!(info.notification_relay_url, "");
    }

    /// Neither herdr nor tmux (zellij-only server) with a relay URL → push is
    /// unreachable, so neither the capability nor the URL is advertised even
    /// though a relay is set: don't dangle a capability the server can never
    /// fulfil.
    #[tokio::test]
    async fn get_version_with_relay_but_no_event_source_does_not_advertise_push() {
        // `MuxrService::new()` builds a zellij-only backend set.
        let service = MuxrService::new().with_notify_relay_url(Some(RELAY.to_owned()));

        let info = version(&service).await;

        assert!(
            !has(&info, "push-notifications"),
            "a zellij-only server must not advertise push even with a relay URL: {:?}",
            info.capabilities
        );
        assert_eq!(
            info.notification_relay_url, "",
            "notification_relay_url must stay empty without an event source"
        );
    }

    /// A zellij-only server advertises `mouse-input`, `split-direction` and
    /// `pane-text`.
    #[tokio::test]
    async fn zellij_only_server_advertises_mouse_input_split_direction_and_pane_text() {
        let service = MuxrService::new().with_notify_relay_url(Some(RELAY.to_owned()));
        assert_eq!(
            version(&service).await.capabilities,
            [
                "mouse-input",
                "split-direction",
                "pane-text",
                "session-clients",
                "attach-view-only"
            ]
        );
    }

    // ── "pane-text" capability ───────────────────────────────────────────────

    /// Advertised iff at least one served backend reads pane text: a set whose
    /// backends all keep the unsupported default hides it, and one reading
    /// backend beside them shows it.
    #[tokio::test]
    async fn pane_text_is_advertised_iff_a_served_backend_reads_it() {
        use crate::grpc::helpers::create_test_support::RecordingCreates;

        let without = || Arc::new(RecordingCreates::default()) as _;
        let none = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Herdr, without()),
            (BackendKind::Tmux, without()),
        ]));
        let info = version(&none).await;
        assert!(!has(&info, "pane-text"), "{:?}", info.capabilities);

        let one = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Herdr, without()),
            (BackendKind::Zellij, Arc::new(ZellijBackend) as _),
        ]));
        let info = version(&one).await;
        assert!(has(&info, "pane-text"), "{:?}", info.capabilities);
    }

    // ── "pane-streams" capability ────────────────────────────────────────────

    /// Advertised iff at least one served backend serves pane streams. The
    /// stand-ins here keep the unsupported default, so a server made of them
    /// hides it and a serving stand-in beside them shows it; the real backends
    /// are checked in the test below.
    #[tokio::test]
    async fn pane_streams_is_advertised_iff_a_served_backend_serves_them() {
        use crate::grpc::helpers::create_test_support::RecordingCreates;
        use crate::grpc::pane_stream_ops::tests::StreamBackend;

        let without = || Arc::new(RecordingCreates::default()) as _;
        let none = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Zellij, Arc::new(ZellijBackend) as _),
            (BackendKind::Herdr, without()),
            (BackendKind::Tmux, without()),
            (BackendKind::Rex, without()),
        ]));
        let info = version(&none).await;
        assert!(!has(&info, "pane-streams"), "{:?}", info.capabilities);

        let one = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Zellij, Arc::new(ZellijBackend) as _),
            (BackendKind::Rex, Arc::new(StreamBackend::default()) as _),
        ]));
        let info = version(&one).await;
        assert!(has(&info, "pane-streams"), "{:?}", info.capabilities);
    }

    /// The real backends: herdr and rex serve pane streams, zellij and tmux do
    /// not, so the capability shows for either of the first two alone and stays
    /// hidden on a zellij-and-tmux server. Constructing them opens nothing.
    #[tokio::test]
    async fn pane_streams_follows_the_real_backends() {
        use crate::multiplexer::{HerdrBackend, RexBackend, TmuxBackend};

        let herdr = || Arc::new(HerdrBackend::from_env()) as _;
        let rex = || Arc::new(RexBackend::new("/nonexistent/rex.sock".into())) as _;
        let zellij = || Arc::new(ZellijBackend) as _;

        let mut neither = vec![(BackendKind::Zellij, zellij())];
        if let Ok(tmux) = TmuxBackend::from_env() {
            neither.push((BackendKind::Tmux, Arc::new(tmux) as _));
        }
        let cases = [
            (neither, false),
            (
                vec![
                    (BackendKind::Zellij, zellij()),
                    (BackendKind::Herdr, herdr()),
                ],
                true,
            ),
            (
                vec![(BackendKind::Zellij, zellij()), (BackendKind::Rex, rex())],
                true,
            ),
            (
                vec![(BackendKind::Herdr, herdr()), (BackendKind::Rex, rex())],
                true,
            ),
        ];
        for (backends, expected) in cases {
            let service = MuxrService::with_backends(BackendSet::new(backends));
            let info = version(&service).await;
            assert_eq!(
                has(&info, "pane-streams"),
                expected,
                "{:?}",
                info.capabilities
            );
        }
    }

    // ── latest_version ───────────────────────────────────────────────────────

    /// No update state handed in (the default, and what a server with the
    /// check disabled has) → `latest_version` stays empty.
    #[tokio::test]
    async fn get_version_reports_no_latest_version_by_default() {
        let info = MuxrService::new()
            .get_version_impl(Request::new(Empty {}))
            .await
            .expect("GetVersion must not error")
            .into_inner();
        assert_eq!(info.latest_version, "");
    }

    /// The shared update state is read on every call, so a value the check
    /// task stores after the service was built is reported.
    #[tokio::test]
    async fn get_version_reports_the_shared_update_state() {
        let update = crate::update::UpdateState::default();
        let service = MuxrService::new().with_update_state(update.clone());
        update.set_latest(Some("9.9.9".to_owned()));
        let info = service
            .get_version_impl(Request::new(Empty {}))
            .await
            .expect("GetVersion must not error")
            .into_inner();
        assert_eq!(info.latest_version, "9.9.9");

        update.set_latest(None);
        let info = service
            .get_version_impl(Request::new(Empty {}))
            .await
            .expect("GetVersion must not error")
            .into_inner();
        assert_eq!(info.latest_version, "");
    }

    // ── "host-vitals" capability ─────────────────────────────────────────────

    /// Absent while the monitor is disabled (or never supplied), present while
    /// enabled, and it follows the handle through a runtime flip.
    #[tokio::test]
    async fn host_vitals_capability_follows_the_monitor_handle() {
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let monitor = crate::monitor::MonitorHandle::new(stop_rx);
        let service = MuxrService::new().with_monitor(monitor.clone());

        assert!(!has(&version(&service).await, "host-vitals"));
        assert!(!has(&version(&MuxrService::new()).await, "host-vitals"));

        monitor.set_enabled(true);
        assert!(has(&version(&service).await, "host-vitals"));

        monitor.set_enabled(false);
        assert!(!has(&version(&service).await, "host-vitals"));
    }

    /// `signals-extended` is advertised exactly when `host-vitals` is, and never alone.
    #[tokio::test]
    async fn signals_extended_capability_follows_host_vitals() {
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let monitor = crate::monitor::MonitorHandle::new(stop_rx);
        let service = MuxrService::new().with_monitor(monitor.clone());

        assert!(!has(&version(&service).await, "signals-extended"));

        monitor.set_enabled(true);
        assert!(has(&version(&service).await, "host-vitals"));
        assert!(has(&version(&service).await, "signals-extended"));

        monitor.set_enabled(false);
        assert!(!has(&version(&service).await, "host-vitals"));
        assert!(!has(&version(&service).await, "signals-extended"));
    }

    /// `attach-view-only` is always advertised.
    #[tokio::test]
    async fn attach_view_only_capability_is_always_advertised() {
        let service = MuxrService::new();
        assert!(has(&version(&service).await, "attach-view-only"));
    }

    // ── "agents" capability ──────────────────────────────────────────────────

    async fn capabilities(service: &MuxrService) -> Vec<String> {
        service
            .get_version_impl(Request::new(Empty {}))
            .await
            .expect("GetVersion must not error")
            .into_inner()
            .capabilities
    }

    /// A zellij-only server has no backend reporting agents → no capability.
    #[tokio::test]
    async fn zellij_only_server_does_not_advertise_agents() {
        let caps = capabilities(&MuxrService::new()).await;
        assert!(
            !caps.iter().any(|c| c == "agents"),
            "zellij-only must not advertise agents: {caps:?}"
        );
    }

    /// A served backend that `supports_agents()` (the herdr fake) → advertised,
    /// alongside a co-served zellij backend.
    #[tokio::test]
    async fn herdr_agents_backend_advertises_agents() {
        let service = MuxrService::with_backends(BackendSet::new(vec![
            (BackendKind::Zellij, Arc::new(ZellijBackend) as _),
            (
                BackendKind::Herdr,
                Arc::new(crate::grpc::agent_ops::tests::AgentsBackend::default()) as _,
            ),
        ]));
        let caps = capabilities(&service).await;
        assert!(
            caps.iter().any(|c| c == "agents"),
            "an agents backend must advertise agents: {caps:?}"
        );
        assert!(
            caps.iter().any(|c| c == "mouse-input"),
            "existing flags kept"
        );
        assert!(
            caps.iter().any(|c| c == "agent-state-since"),
            "an agents backend must advertise agent-state-since: {caps:?}"
        );
    }

    #[tokio::test]
    async fn zellij_only_server_does_not_advertise_agent_state_since() {
        let caps = capabilities(&MuxrService::new()).await;
        assert!(!caps.iter().any(|c| c == "agent-state-since"), "{caps:?}");
    }

    // ── "agents-stream" capability ───────────────────────────────────────────

    /// No event bus → no live agent feed → no `agents-stream`, even with an
    /// agents backend served.
    #[tokio::test]
    async fn without_an_event_bus_agents_stream_is_not_advertised() {
        let service = MuxrService::with_backends(BackendSet::single(
            BackendKind::Herdr,
            Arc::new(crate::grpc::agent_ops::tests::AgentsBackend::default()),
        ));
        let caps = capabilities(&service).await;
        assert!(
            !caps.iter().any(|c| c == "agents-stream"),
            "no bus must not advertise agents-stream: {caps:?}"
        );
        assert!(caps.iter().any(|c| c == "agents"), "ListAgents still works");
    }

    /// A bus handed to the service → `agents-stream` advertised.
    #[tokio::test]
    async fn with_an_event_bus_agents_stream_is_advertised() {
        let (bus, _rx) = tokio::sync::broadcast::channel(4);
        let service = MuxrService::with_backends(BackendSet::single(
            BackendKind::Herdr,
            Arc::new(crate::grpc::agent_ops::tests::AgentsBackend::default()),
        ))
        .with_event_bus(Some(bus));
        let caps = capabilities(&service).await;
        assert!(
            caps.iter().any(|c| c == "agents-stream"),
            "a bus must advertise agents-stream: {caps:?}"
        );
    }
}
