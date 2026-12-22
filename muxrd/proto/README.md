# Muxr client API (`muxr.v1`)

The gRPC contract muxrd serves: package `muxr.v1`, service `Muxr`, one file
per domain under `muxr/v1/`, with this directory (`muxrd/proto/`) as the
include root. Imports are written `muxr/v1/<file>.proto`. The comments in
each file state what a single RPC, message or field means; this page states
the rules that need more than a line and the ones several RPCs share.

| File | Contents |
|---|---|
| `muxr/v1/muxr.proto` | `service Muxr`: all RPCs, grouped by domain |
| `muxr/v1/common.proto` | `Empty`, `Backend`, `ActionAck`, `SessionRef`, `PaneTarget`, `TabTarget` |
| `muxr/v1/version.proto` | `BackendVersion`, `VersionInfo` |
| `muxr/v1/auth.proto` | `LoginRequest`, `LoginResponse`, `TokenInfo`, `TokenList`, `CreateTokenReq`, `RevokeTokenReq` |
| `muxr/v1/push.proto` | `RegisterPushTargetReq`, `ListPushTargetsReq`, `PushTargetInfo`, `ListPushTargetsResp`, `RemovePushTargetReq` |
| `muxr/v1/terminal.proto` | `ClientFrame`, `ServerFrame`, `AttachReq`, `Resize`, `MouseKind`, `MouseInput`, `ControlEvent`, `WatchPanesReq`, `PaneStreamFrame`, `PaneLayoutEvent`, `PaneRender`, `PaneGone` |
| `muxr/v1/session.proto` | `SessionList`, `SessionInfo`, `RenameSessionReq`, `CreateSessionReq`, `SessionClientsReq`, `SessionClientList`, `SessionClient` |
| `muxr/v1/layout.proto` | `Layout`, `TabMsg`, `PaneMsg` |
| `muxr/v1/pane.proto` | `WriteToPaneReq`, `NewPaneReq`, `SplitDirection`, `RenamePaneReq`, `ResizeDirection`, `ResizeKind`, `ResizePaneReq`, `ToggleFullscreenReq`, `ScrollDirection`, `ScrollReq`, `PaneTextReq`, `PaneText` |
| `muxr/v1/tab.proto` | `NewTabReq`, `RenameTabReq` |
| `muxr/v1/space.proto` | `Space`, `SpaceList`, `SwitchSpaceReq`, `CreateSpaceReq`, `RenameSpaceReq`, `CloseSpaceReq` |
| `muxr/v1/agent.proto` | `AgentStatus`, `AgentMark`, `AgentMsg`, `AgentSummary`, `AgentList`, `AgentEvent` |
| `muxr/v1/monitor.proto` | `VitalsDetail`, `WatchVitalsRequest`, `VitalsEvent`, `HostInfo`, `LoadAverage`, `HostMemory`, `DiskVolume`, `NetInterface`, `HostTemperature`, `VitalsSample`, `HistoryRange`, `VitalsHistoryRequest`, `VitalsHistory`, `SeriesKind`, `HistorySeries`, `ProcessSort`, `WatchProcessesRequest`, `ProcessState`, `ProcessRow`, `ProcessSnapshot`, `ProcessSignal`, `SignalProcessRequest` |

## Compiling

muxrd's `build.rs` collects every `.proto` below this directory (in sorted
order, skipping names that start with `.`) and compiles them with
`tonic-prost-build`, include root `proto`. The generated module is
`muxr.v1`, included by `src/lib.rs`. The build also writes a
`FileDescriptorSet` that the wire-surface test reads.

A client compiles all thirteen files with this directory as the include root,
for example:

```sh
protoc -I muxrd/proto --descriptor_set_out=/dev/null muxrd/proto/muxr/v1/*.proto
grpcurl -import-path muxrd/proto -proto muxr/v1/muxr.proto <host>:<port> muxr.v1.Muxr/GetVersion
```

## Compatibility

The wire is frozen by `muxrd/tests/wire_surface.golden`: a canonical listing
of every RPC, message field and enum value of `muxr.v1`, rendered from the
descriptor set and compared by `cargo test -p muxrd --test wire_surface`. A
change to that listing is a wire change. Moving a definition between files,
or editing a comment, never changes it. When a wire change is intended,
review it and regenerate the golden:

```sh
UPDATE_WIRE_GOLDEN=1 cargo test -p muxrd --test wire_surface
```

`buf.yaml` sets the `PACKAGE` breaking-change rules. It has no lint block:
the existing names (the `Req` suffixes, enums whose zero value is not
`*_UNSPECIFIED`) predate buf's `STANDARD` rules and are not renamed, because
renaming them would break every generated client.

## Authentication

`GetVersion` and `Login` need no authentication. Every other RPC needs
`authorization: Bearer <session_token>`, the token `Login` returns.

`Login` takes a persistent auth token, the kind zellij's
`web_authentication_tokens` creates (and that `CreateToken` creates).
`remember_me` selects a session token that lives 28 days instead of about
five minutes. An auth token is either read-write or read-only, and the
session token inherits that tier; `LoginResponse.is_read_only` reports it so
a client can disable the controls the server would refuse.

A **read-only** token may:

- call every read: `ListSessions`, `GetLayout`, `GetSpaces`, `ListAgents`,
  `WatchAgents`, `GetPaneText` (see [Pane text](#pane-text)), `ListSessionClients` (see
  [Session clients](#session-clients)), `WatchVitals`,
  `GetVitalsHistory`, `WatchProcesses` (command lines empty, see
  [Host vitals](#host-vitals));
- navigate its own view: `GoToTab`, `FocusPane`, `ScrollPane`,
  `SwitchSpace`;
- `AttachTerminal`, resume hints included (see [Resume hints](#resume-hints));
- `WatchPanes`, limited to the tab its own attach shows (see
  [Pane streams](#pane-streams)).

Everything that mutates session content or shared layout is refused with
`PERMISSION_DENIED`: `WriteToPane`, `ClosePane`, `NewPane`, `RenamePane`,
`ResizePane`, `TogglePaneFloating`, `TogglePaneFullscreen`, `NewTab`,
`CloseTab`, `RenameTab`, `RenameSession`, `KillSession`, `CreateSession`,
`CreateSpace`, `RenameSpace`, `CloseSpace`, `SignalProcess`. `ResizePane` is refused even
though it looks like navigation: a resize has no per-connection routing and
changes the layout every client sees.

Token management (`CreateToken`, `ListTokens`, `RevokeToken`) and the push
device registry (`RegisterPushTarget`, `ListPushTargets`,
`RemovePushTarget`) are admin-gated: a read-only token is refused with
`PERMISSION_DENIED`. Token management wraps the same zellij
`web_authentication_tokens` operations the zellij CLI uses. The token secret
leaves the server once, in the `CreateToken` answer; `ListTokens` returns
metadata only. Device names and handle prefixes are sensitive fleet
metadata, and registration and removal mutate, which is why the registry is
admin-gated.

A push handle is an opaque capability issued by the notification relay. No
RPC ever returns it in full; `ListPushTargets` gives only its first 8 hex
characters, enough to tell devices apart in a UI and never enough to
reconstruct the handle. Registering a `device_name` that already exists
replaces that entry, which is how a client refreshes its handle.

## Capabilities

`VersionInfo.capabilities` lists additive feature flags. A client must
ignore values it does not know.

| Flag | Meaning when present | When absent |
|---|---|---|
| `mouse-input` | `AttachTerminal` understands `ClientFrame.mouse`. | Do not send mouse frames. |
| `push-notifications` | The server has a notification relay configured; `notification_relay_url` names it. | Push is unsupported. |
| `agents` | At least one served backend reports agents: `ListAgents` can return entries, and `PaneMsg.agent` and `SessionInfo.agents` may be set. | `ListAgents` answers empty and those fields stay unset. |
| `agents-stream` | `WatchAgents` delivers live agent changes. | `WatchAgents` sends its one snapshot and ends; poll `ListAgents` instead. |
| `agent-state-since` | At least one served backend reports agents: `AgentMsg.state_since_unix_s` and `AgentMark.state_since_unix_s` are filled (see [Time in state](#agent-state-since)). | Both fields are 0; show no duration. |
| `split-direction` | Every enabled backend honours `NewPaneReq.direction`: `RIGHT` puts the new pane to the right of the pane it splits, `DOWN` below it. | The field is ignored and the backend places the pane itself. |
| `pane-text` | At least one served backend answers `GetPaneText` with text (see [Pane text](#pane-text)). | Do not call `GetPaneText`; every session answers `ok = false`, `unsupported:`. |
| `session-clients` | Always: `ListSessionClients` is served (see [Session clients](#session-clients)). | Do not call `ListSessionClients`. |
| `attach-view-only` | Always: `AttachReq.view_only` is honoured (see [View-only attach](#view-only-attach)). | Do not offer view-only attach: an older daemon ignores field 8 and attaches read-write. |
| `pane-streams` | At least one served backend serves `WatchPanes` (see [Pane streams](#pane-streams)). A session of another backend still answers `UNIMPLEMENTED`, and a backend whose peer lacks what it needs answers `FAILED_PRECONDITION`. | Do not call `WatchPanes`; show the single attached pane. |
| `host-vitals` | Host monitoring is on: `WatchVitals`, `GetVitalsHistory`, `WatchProcesses` and `SignalProcess` are served. Read at call time, so it can appear or vanish between calls. | Do not call those four RPCs; they answer `FAILED_PRECONDITION`. |
| `signals-extended` | Host monitoring is on and `SignalProcess` accepts `PROCESS_SIGNAL_STOP`, `CONT`, `QUIT`, `USR1` and `USR2` as well as `TERM`, `KILL`, `INT` and `HUP`. Always advertised together with `host-vitals`. | Send only `TERM`, `KILL`, `INT` or `HUP`. An older daemon answers the five new values with `INVALID_ARGUMENT`. |

`NewPaneReq.direction` (`SplitDirection`) picks where a new tiled pane goes
relative to the pane it splits. `UNSPECIFIED` (the default) keeps the
backend's own placement, the behaviour before the field existed. It is
honoured only when the server advertises `split-direction`; otherwise it is
ignored. A floating pane takes no direction: `floating = true` with `RIGHT`
or `DOWN` is refused with `ok = false` and nothing is created.

`VersionInfo.notification_relay_url` is the relay clients register devices
with. Empty means the server has no relay configured, and the client must
treat push notifications as unsupported. `RegisterPushTarget` fails with
`FAILED_PRECONDITION` on such a server.

`VersionInfo.latest_version` is the newest released muxrd version, as plain
`MAJOR.MINOR.PATCH`, and is set only when that release is newer than
`server_version`. The server does the comparison; a client shows the value
and compares nothing. Empty means there is nothing to report: the server is
current, has not completed a check yet, or has its daily check disabled. The
field is additive and has no capability flag: an older client ignores it, and
an older server leaves it empty.

## Attach

`AttachTerminal` is one bidirectional stream per terminal view: the client
sends `ClientFrame`s, the server sends `ServerFrame`s.

- The **first** `ClientFrame` of every stream must be `attach`
  (`AttachReq`): the session and the initial `rows` and `cols`. After it, the
  client sends `input` (raw bytes for the focused pane), `resize` and, with
  the `mouse-input` capability, `mouse`.
- The server sends `render` (raw ANSI bytes of the session) and `control`
  (`ControlEvent`, an out-of-band `kind` and `payload`). The first frame the
  server sends is a `control` event of kind `connection_id`; see
  [Routing](#routing).

A herdr stream shows one pane. A zellij stream is the whole composited
session and follows the zellij server's own focus.

### Mouse input

`MouseInput` coordinates are **zero-based cells** in this stream's own grid:
the grid that `AttachReq` and `Resize` `rows` and `cols` established, and
the one `GetLayout` reports geometry in. The multiplexer resolves the pane
under the position, then either forwards the event to the pane's
application (when that application captured the mouse) or scrolls the pane
itself. Only the wheel kinds exist; press and drag would be added as new
`MouseKind` values.

### Resume hints

A reconnecting client may name the space, tab and pane it was last viewing,
so the fresh attach lands there instead of on the backend's daemon-global
focus:

- `resume_space_id`: the opaque herdr workspace id `GetSpaces` and
  `SwitchSpace` use. Empty = the daemon's active-or-first workspace. This is
  the hint that survives a server restart.
- `resume_tab_id`: `GetLayout`'s `TabMsg.tab_id`. 0 = no tab hint. It needs
  no corroboration.
- `resume_pane_id`: `GetLayout`'s `PaneMsg.id`. 0 = no pane hint. It is
  honoured **only** when `resume_tab_id` is also set and the pane sits in
  that tab; a pane hint without a tab hint is ignored even when it would
  resolve. Send tab and pane together.

The hints are best-effort. Resolution falls through pane, then tab, then
space on anything stale, unknown or uncorroborated, and an unresolvable
hint **never** fails the attach: it degrades to the next hint, and with no
usable hint the attach shows the session's currently focused pane, exactly
as when no hint is sent.

Hints are honoured for every attach, read-only included, with the same
resolution and fall-through. This stays inside the read-only boundary in
the same way `FocusPane`, `GoToTab` and `SwitchSpace` do: it is navigation
within the viewer's own stream and moves nothing for anybody else, and it
discloses nothing new, because a read-only token can already read every
space's tab and pane structure through `GetSpaces` and `GetLayout`.

Hints apply to herdr sessions only. A zellij attach ignores them.

### Client instance id

`AttachReq.client_instance_id` is an opaque id the **client** chooses for
one client view, for example one terminal screen in the app, and keeps
stable across every re-attach of that view (a network change, a resume
from background). It must be unique per view, for example a UUID minted
once per mounted view. The server never interprets it; it only compares it
for equality.

- When an attach arrives with a non-empty id and an earlier attach that is
  still live carries the **same** id under the **same** authenticated bearer
  token, the earlier attach is torn down (its stream ends and its backend
  client detaches) and the new one takes its place. A stale connection the
  server cannot yet see as dead therefore does not linger as an extra
  client. The new attach never waits for that teardown.
- Eviction is scoped to the authenticated token: the same id under a
  different token never touches another token's attach, and two different
  ids under one token never evict each other. Read-only and read-write
  tokens behave the same.
- Empty = no eviction either way: the attach neither evicts nor can be
  evicted.
- An id longer than 128 bytes is ignored (treated as empty), never rejected.
- Order is the server's receipt of the attach request: the later-received
  attach wins, even if its predecessor's setup finishes later.

## Space-scoped layout reads

`GetLayout` reads `SessionRef.space_id` (every other RPC taking a
`SessionRef` ignores it):

- Empty = the space the relay focused for this connection, or else the
  backend's active-or-first workspace.
- Non-empty = an opaque herdr space id. The answer is **that** space's tabs
  and panes, and the read never moves this connection's focus or the
  daemon's. On a spaces backend the id addresses the space directly:
  `session` neither narrows nor disambiguates it.
- Naming the connection's **own** current space answers with the same
  per-connection `active` and `is_focused` view the empty path gives; a
  foreign space answers with the backend's raw values.
- An id naming no live space answers `NOT_FOUND`, distinct from a real
  space that happens to be empty. Every other backend failure is a terse
  `INTERNAL` that never carries the daemon's error chain.
- A backend without spaces (zellij) rejects a non-empty value with
  `INVALID_ARGUMENT`.

**Read-only trade-off (deliberate).** `GetLayout` is a read, so, like
`GetSpaces`, it is not gated by the read-only check. A read-only token can
therefore enumerate the daemon's spaces with `GetSpaces` and read the tab
and pane **structure** of every one of them through `space_id`, not just the
space its own connection is viewing; the `NOT_FOUND` answer also tells it
which ids exist. Pane **content** is available through an attach or
through `GetPaneText`, under the rule stated in [Pane text](#pane-text),
and nothing on this path mutates or moves focus. `GetLayout` and `GetSpaces` are one
disclosure surface and must agree: do not add a read-only rejection to one
without revisiting the other. `ListAgents` and `WatchAgents` belong to the
same surface (agent kinds, names, titles and summaries are structure, not
pane content).

`SessionInfo.space_count` gives the number of spaces per session in the
`ListSessions` answer, so a client can show it without calling `GetSpaces`
per session.

## Routing

Several clients can attach to one session, each viewing a different pane,
tab or space. Per-connection routing makes an RPC act on the view of the
stream that sent it rather than on the backend's shared focus.

`AttachTerminal` mints a connection id for every stream and sends it as the
stream's first server frame, a `ControlEvent` with `kind` `connection_id`
and the id as `payload`. The client echoes it in the `connection_id` field
of `SessionRef`, `PaneTarget`, `TabTarget`, `NewPaneReq`, `NewTabReq`,
`SwitchSpaceReq`, `CreateSpaceReq`, `RenameSpaceReq` and `CloseSpaceReq`, so
the RPC is routed to that stream's relay and not to another relay on the
same session. Empty = legacy routing, scoped to the session.

### Routed create

`NewPane`, `NewTab` and `CreateSpace` share one contract when
`connection_id` names a live connection on herdr. The new object is created
without moving herdr's focus, and that connection's stream is re-pointed at
it: `NewPane` splits the connection's attached pane, `NewTab` creates the
tab in the connection's space, `CreateSpace` switches the connection to the
new space. A non-empty id naming no live connection is refused ("reattach
required").

The answer:

| `ok` | `info` | `error` | Meaning |
|---|---|---|---|
| true | new id | | Created, and this connection now shows it. |
| false | new id (same format) | starts with `created-not-attached:` | Created, but this connection could not be re-pointed at it. Do not create it again; reattach to reach it. |
| false | empty | starts with `create-outcome-unknown:` | The server cannot tell whether it was created (e.g. no answer in time). Re-read the layout before retrying. |
| false | | anything else | Nothing was created. |

The new id is `terminal_<id>` for a pane, the new tab id for a tab, and the
new space id for a space. On zellij, which has no per-connection create, the
id is not used for routing and the request takes the legacy path.

## Fullscreen hint

To toggle fullscreen the server needs three facts about the target pane:
whether it is floating, whether floating panes are visible in its tab, and
whether it is the focused floating pane. A client that already polls them
(`PaneMsg.is_floating`, `TabMsg.floating_panes_visible`,
`PaneMsg.is_focused`) sends them in `ToggleFullscreenReq`, which spares the
server a synchronous backend query on the interaction path.

`has_floating_hint` is the presence flag. proto3 bools default to false, so
an all-false hint cannot be told apart from no hint. A caller that knows the
floating state must set `has_floating_hint = true`, and the server then
trusts the three bools. With `has_floating_hint = false` (e.g. a target-only
request) the server ignores them and queries the live state, so a caller
without a hint can never silently send a floating pane down the tiled path.
`target_is_focused_floating` is true only when the target is the focused,
visible floating pane (`target_is_floating && floating_visible &&
is_focused`).

## Pane text

`GetPaneText` (`PaneTextReq` → `PaneText`) reads a bounded plain-text
snapshot of one pane without attaching to it: no client is created, and no
focus moves and nothing is resized on any backend. It is advertised by the
`pane-text` capability and is a read, permitted for read-only tokens. A
read-only token can read the visible text of every non-plugin pane of a
session on zellij, herdr and rex, where a read-only attach can already
navigate to every pane; on tmux a read-only token can read only the panes
the read-only attach shows: the active window, or only its zoomed pane,
because a read-only tmux attach cannot change windows or unzoom (any other
pane, or one the layout does not list, is answered `ok = false`). Read-write tokens can
read any non-plugin pane. Pane text is session-wide: it is not scoped to the
caller's herdr space.

- `PaneTextReq.session` is a `SessionRef`. `session` is resolved and
  checked exactly as for `GetLayout`; `connection_id` follows the
  [Routing](#routing) rules but never selects a relay, because the pane is
  addressed by its id and the read moves nothing; `space_id` is ignored.
- `pane_id` is `GetLayout`'s `PaneMsg.id`. A plugin pane (`is_plugin =
  true`), which `GetLayout` never lists, is refused with `ok = false`.
- `max_lines` counts lines from the bottom of the pane: 0 means 40, and
  anything else is clamped to 1..=200.

The answer's `lines` are the pane's last visible lines, top to bottom, as
plain text: escape sequences and control characters are removed (a tab is
kept), trailing whitespace is dropped and trailing blank lines are trimmed,
so an empty pane answers `ok = true` with no lines. Each line is at most 512
bytes, cut on a character boundary. `truncated` is true when lines past
`max_lines` were left out or a line was cut. `cols` and `rows` are the pane's
size in cells; 0 when the backend did not report it.

`ok = false` means nothing was read; `error` says why. A pane the session
does not hold is such an answer, not a status. A backend that cannot read
pane text answers `ok = false` with `error` starting `unsupported:`. A
missing `session` or a malformed session id answers `INVALID_ARGUMENT`, an
unknown session `NOT_FOUND`, and a backend failure a terse `INTERNAL`.

| Backend | Answers with | How it reads |
|---|---|---|
| zellij | text | the `DumpScreen` action of that pane's viewport, without a file path, over a non-attached CLI connection; the pane's size from the session's layout |
| tmux | text | `capture-pane -p` on the pane, after checking that the session holds it |
| rex | text | the terminal's `com.superlogical.terminal.format` output as `text`, read from its end, and its `com.superlogical.terminal.size`, on the connection that joins no session |
| herdr | text | `pane.read` with source `visible` on the JSON control socket, which attaches nothing and moves no focus; `cols` and `rows` are 0 (the answer has no size). A herdr without `pane.read` answers `ok = false` with `unsupported:` |

## Writing to a pane

`WriteToPane` (`WriteToPaneReq` -> `ActionAck`) sends bytes to a pane's
terminal. It needs no attach on zellij, tmux, rex or herdr. On herdr it is
herdr's `pane.send_text`: the bytes reach the pane raw (ESC, CR and Ctrl-C
included) and herdr's focus does not move. herdr takes **text only**: bytes
that are not valid UTF-8 answer `ok = false` (`error` says herdr accepts text
only) and nothing is sent. A herdr without `pane.send_text` answers
`ok = false` with an `unsupported` error, as does a plugin pane ref; an
unknown pane is `ok = false` too.

## Session clients

`ListSessionClients` (`SessionClientsReq` -> `SessionClientList`) lists the
terminal attaches muxrd holds on one session. It is advertised by the
`session-clients` capability and is a read, permitted for read-only tokens.
A read-only token sees only its own attaches (rows with `is_caller = true`;
a read-only caller with no attach of its own gets an empty list). "Own"
means attaches made with the same token, so holders of one shared read-only
token see each other's attaches, and `is_caller` does not mean "this
connection". A read-write token sees all muxrd attaches on the
session.

- `SessionClientsReq.session` is a `SessionRef`; only `session` is read. It is
  resolved as for `GetLayout`: a missing `session` or a malformed session id
  answers `INVALID_ARGUMENT`. A session that does not exist, or that has no
  attach through muxrd, answers an empty list, not an error.
- Every `AttachTerminal` stream is listed, on every backend. Native
  multiplexer clients (a terminal attached to the session without muxrd) are
  **not** listed, and `SessionInfo.connected_clients` keeps its meaning (the
  same count of muxrd attaches).
- Rows of other sessions never appear. Rows are ordered oldest attach first.

Each `SessionClient` is `cols` and `rows` (the client's current terminal
size, following its `Resize` frames; the same floored size the backend
uses), `read_only` (the attach's credential is read-only), `is_caller` (the
attach was made with the same session token, that is the same login, as this
call) and `attached_unix_s` (the wall-clock second the attach registered).
A row disappears when its stream ends, whatever the reason.

Clients are anonymous apart from `is_caller`: rows carry **no token name**,
because muxrd cannot resolve a login to its token's name.

## View-only attach

`AttachReq.view_only` (field 8, `bool`) asks for a watch-only attach with a
read-write credential. The attach is opened exactly as a read-only
credential's attach is on every backend (tmux `-r`; rex without block
ownership or terminal resize; zellij and herdr render-only: input and
non-wheel mouse frames dropped), and `ListSessionClients` lists it with
`read_only = true`.

Unary RPCs made with the same credential keep the credential's rights. A
unary RPC that names the view-only attach's own `connection_id` is carried
out by that attach's read-only backend client: creates apply, and so does
the fullscreen toggle on zellij and herdr; tmux and rex refuse the
fullscreen toggle with `ok:false`; tab and pane moves behave as on a
read-only attach (tmux refuses them, rex moves only that view). A request
without a matching `connection_id` is never routed to a view-only attach.

The flag never widens anything: a read-only credential's attach is view-only
whatever the flag says. A daemon without the `attach-view-only` capability
ignores field 8 and attaches **read-write**, so a client must offer
view-only attach only when the capability is present.

## Closing a space

On herdr a space can be the **primary** of a worktree group: the workspaces
for its linked git worktrees share its repository key, and herdr closes the
whole group as one unit.

`CloseSpaceReq.close_group` is opt-in and defaults to false, so a client
that does not know the field gets the safe behaviour:

- `false`: close only the named space. herdr refuses to close a group
  primary, and muxrd answers `ActionAck{ok: false}` naming the group and how
  to proceed. That refusal is the intended outcome, not an error to route
  around: it is how the operator learns that closing one space would have
  destroyed several.
- `true`: remove the primary and every linked-worktree space with it. The
  ack's `info` names each space removed, so the client can reconcile its
  space list. muxrd still refuses a group close that would leave the daemon
  with no spaces.

## Agents

An agent is an interactive coding-assistant CLI the backend has recognised
in a pane. Only backends that report agents (capability `agents`) populate
the agent fields; every other backend answers an empty `AgentList`.
`PaneMsg.agent` is unset when its pane runs no agent. `SessionInfo.agents`
is unset when the backend reports no agents, the session is resurrectable,
or the agent query failed or timed out; that never drops the session from
the list.

### ListAgents

`ListAgents` returns every agent in the session, across all of its spaces,
not just the space this connection is viewing. Only `SessionRef.session` is
read; `connection_id` and `space_id` are ignored. It is not relay-routed:
it reads the backend directly and moves no focus. It is a read, permitted
for read-only tokens.

Order is most urgent first: blocked, then done, working, idle, unknown;
within one status, the newest state change first (larger
`AgentMsg.change_seq`). `AgentList.summary` counts the agents and is always
set, even when the list is empty; `AgentSummary.kinds` lists distinct kinds
in that same order, at most 8.

A backend without an agent concept (e.g. zellij) answers an empty
`AgentList`, never an error. Errors:

- an unknown backend token in the session id, or a rejected session name:
  `INVALID_ARGUMENT`;
- a known backend this server is not driving: `NOT_FOUND`;
- a session name the backend does not know: `NOT_FOUND`;
- a backend failure or timeout: `INTERNAL`.

### WatchAgents

`WatchAgents` watches the same session-wide inventory. It is a read,
permitted for read-only tokens, not relay-routed, reads only
`SessionRef.session`, and is advertised by the `agents-stream` capability.

- The stream opens with one `snapshot`: exactly what `ListAgents` would
  answer.
- Then deltas: a `changed` per agent whose state moved, carrying the
  agent's whole current `AgentMsg` (not a diff; insert or replace by
  `pane_id`), and a `removed_pane_id` when an agent's pane closes or its
  agent leaves the inventory.
- A transition may arrive as two `changed` messages: the status first, then
  the reconciled row once the server's next backend re-read completes
  (re-reads are at least 250 ms apart). The later one is authoritative.
- A server that fell behind its own event feed, or whose feed reconnected to
  the backend, sends a fresh `snapshot`, which replaces everything the
  client holds.
- A backend without an agent concept sends the empty snapshot and ends the
  stream. A server with no live agent event feed sends its one snapshot and
  ends; poll `ListAgents` when `agents-stream` is absent.

Errors are `ListAgents`' own, and come before the first message. After it, a
failed backend re-read never ends the stream: the server keeps what it
already sent and retries in the next window. The session token is
re-validated every 30 s, even while the client is not reading, and a
revoked token ends the stream with `UNAUTHENTICATED`. Otherwise the stream
ends only when the client goes away or the server stops.

### Completion counter

`AgentMsg.completion_seq` is a monotonic counter of the agent's last
completion. proto3 cannot tell 0 from unset, and an agent that has never
completed has no completion counter, so `has_completion_seq` is its
presence flag: read `completion_seq` only when `has_completion_seq` is true.

<a id="agent-state-since"></a>
### Time in state

`AgentMsg.state_since_unix_s` is the Unix second (server wall clock) at
which muxrd first saw the agent in its current status; a client shows
"needs you - 2m" as its own clock minus this value. `0` means unknown. It is
"since muxrd saw it", not the agent's own clock: an agent already in a status
when muxrd starts, or when a backend is first polled, is stamped at that
observation. The stamp changes only when the status (or the agent's kind)
changes, never on a title, summary or output change, and an agent that leaves
the inventory and returns is stamped afresh. `ListAgents`, the `WatchAgents`
events and the `AgentMark` on `GetLayout`'s `PaneMsg.agent` carry the same
value for the same agent. Advertised by the `agent-state-since` capability;
the field is additive, so older clients ignore it.

## Host vitals

`WatchVitals`, `GetVitalsHistory`, `WatchProcesses` and `SignalProcess`
(`muxr/v1/monitor.proto`) report on the machine muxrd runs on, and are gated
by the `host-vitals` capability: a client must not call them unless
`GetVersion` lists it, and each answers `FAILED_PRECONDITION` when
monitoring is off at call time; a stream open when monitoring is switched off
sends one message with `disabled = true` and ends with OK. Every `revision`
increases monotonically for the life of the server process. The two watches
and `GetVitalsHistory` are reads, permitted for read-only tokens;
`SignalProcess` is refused for them with `PERMISSION_DENIED`. A process
command line is never shown to a read-only token, and a full token sees it
only for processes owned by the user muxrd runs as; every other row carries
an empty `command`. Read-only tokens still see every process's pid, name,
user and numbers.

Each stream is paced by its own interval (`WatchVitals` summary 5 s, full
`interval_ms` clamped to 2-10 s, 0 = 3 s; `WatchProcesses` `interval_ms`
clamped to 3-10 s, 0 = 3 s): it gets at most one message per interval,
whatever other clients ask of the server. At most 16 `WatchVitals` and 16
`WatchProcesses` streams are open server-wide; the next open answers
`RESOURCE_EXHAUSTED`. After a lag, `VitalsEvent.lagged` counts the skipped
samples and the event carries the next sample the server still had, which may
itself be older than the newest. `WatchProcesses` `limit` 0 = 50 and above
200 = 200; `pinned_start_unix_s` is ignored when `pinned_pid` is 0, and a
pinned row is matched by pid and start time. A fresh daemon's history is
mostly NaN until the rings fill.

`SignalProcess` answers `PERMISSION_DENIED` for a read-only token,
`FAILED_PRECONDITION` when monitoring is off, and `INVALID_ARGUMENT` for pid 0
or an unspecified or unknown signal. The signals are `TERM`, `KILL`, `INT`
and `HUP`, plus `STOP`, `CONT`, `QUIT`, `USR1` and `USR2` (capability
`signals-extended`, advertised whenever `host-vitals` is). A client gates the
five new values on that capability, because an older daemon answers them with
`INVALID_ARGUMENT`; it must not send one to probe support. A target that is not
found, has changed since it was listed (start time), is not allowed (pid 1,
muxrd itself, a thread id) or
is refused by the operating system comes back as `ActionAck{ok: false}` with
display-only error text: a client treats any `ok: false` as "not signalled"
and must not parse the text. `ok: true` means the signal was sent, not that
the process exited. A full token may signal any process the user muxrd runs as
may signal.

## Pane streams

`WatchPanes` (`WatchPanesReq` -> stream of `PaneStreamFrame`) mirrors the
panes of one tab beside the caller's own `AttachTerminal`: the tab's layout,
then read-only render bytes per pane, so a client can draw the multiplexer's
own split layout with the focused pane still the one interactive attach. It
is advertised by the `pane-streams` capability and is a read, permitted for
read-only tokens under the rule below. It is additive: `AttachTerminal` and
its frames are unchanged.

**It never takes ownership of a pane, never resizes one and never moves any
focus**, on any backend. To act on a mirrored pane a client uses the existing
RPCs (`FocusPane` with its attach's `connection_id`, which re-points the
attach; the stream then follows, see below).

### Request

- `session`: the session id, resolved and checked as for every session RPC
  (`INVALID_ARGUMENT` for a malformed id, `NOT_FOUND` for an unknown session
  or a backend this server does not drive).
- `tab_id`: `GetLayout`'s `TabMsg.tab_id`. 0 = the tab the excluded attach
  shows, followed as that attach moves; with no excluded attach, the
  session's active tab, followed as it changes. Non-zero = that tab only.
- `exclude_connection_id`: the caller's `AttachTerminal` connection id. Its
  pane is listed in the layout but never mirrored, and the stream follows it
  across focus, tab and space moves (the excluded pane and a mirror swap roles
  inside one layout revision). It must name a live attach opened with the
  **same session token** (the same login) on the **same session**; an unknown
  id, another token's attach and an attach of another session all answer the
  same `FAILED_PRECONDITION` ("reattach required"). A view-only attach may be
  the excluded one. When the excluded attach ends, the stream ends (OK); a
  client reopens it with its new connection id after reattaching.
- `max_panes`: 0 = 8; clamped to 16.
- `client_instance_id`: as `AttachReq.client_instance_id`, but for streams:
  a later-received `WatchPanes` with the same non-empty id under the same
  token replaces the earlier one, which ends (OK). Empty = no replacement; an
  id longer than 128 bytes is ignored. Stream ids and attach ids live in
  separate registries: a stream never evicts an attach or the reverse.
  The earlier stream ends as soon as the replacing request has passed its
  checks and holds a stream slot (see Limits), before the new stream's
  backend open: a replacement whose open then fails leaves neither stream, and
  the client opens again. A replacement is never refused for the slot of the
  stream it replaces: it takes that slot over.

**Read-only tokens.** A read-only token may watch only the tab its own attach
shows: it must name that attach in `exclude_connection_id`
(`PERMISSION_DENIED` otherwise), and a non-zero `tab_id` must be the tab that
attach's pane is in now (`PERMISSION_DENIED` otherwise, including while the
attach's pane is not yet known). Its stream always follows the attach, so it
never shows a tab the attach does not. A read-write token may watch any tab.

### Frames and ordering

- The first frame is a `layout` (`PaneLayoutEvent`): the tab id, its area in
  cells, every pane of the tab (the excluded one included, plugin panes never)
  as `PaneMsg` with its rect, the tab's focused pane, the panes over the cap in
  `unmirrored_pane_ids`, and a `revision` that starts at 1 and increases with
  every layout of the stream. A layout is sent again on every layout or focus
  change and whenever the excluded attach moves.
- **A layout precedes any render for its panes.** A `render` (`PaneRender`)
  carries the `revision` of the last layout sent before it; panes the last
  layout does not mirror get no render.
- **A size change is followed by a reset.** A pane's first render after it
  becomes mirrored is a `reset` (a full seed replacing the pane's state), and
  after a pane's grid size changes the next render for it is a `reset` with
  the new size. `cols` and `rows` are set on every reset (the grid the bytes
  were rendered for, which is not necessarily the `PaneMsg` rect: a herdr rect
  includes borders) and 0 on increments. A client drops increments for a pane
  until that pane's first reset; the server never sends one before it.
- `gone` (`PaneGone`): a mirrored pane's render stream ended (the pane closed
  or left the mirror set); other panes keep streaming. A later render for the
  pane is a reset.
- **No increment after a gap.** When the server drops a render of a mirrored
  pane (the excluded attach showed that pane at that moment, even if it has
  since moved back), the next render it sends for the pane is a `reset`; no
  increment of the pane reaches the client in between. A client therefore
  never applies an increment to a state that is missing bytes.
- Panes over the cap are listed in `unmirrored_pane_ids` and get no render; a
  client draws a placeholder. Panes are chosen in layout order.

### Limits

| Limit | Value | Where |
|---|---|---|
| Mirrored panes, default | 8 | `PANE_STREAM_DEFAULT_PANES` |
| Mirrored panes, hard cap | 16 | `PANE_STREAM_MAX_PANES` |
| Increment bytes per mirrored pane | 128 KiB per 1 s window | `PANE_STREAM_BYTE_BUDGET`, `PANE_STREAM_BUDGET_WINDOW` |
| Pane streams open at once, server-wide | 16 | `PANE_STREAM_MAX_STREAMS` |
| Pane streams open at once, per session token | 4 | `PANE_STREAM_MAX_STREAMS_PER_TOKEN` |

(constants in `muxrd/src/multiplexer/types.rs`). The byte budget is applied per
pane: once a pane's increments pass it inside a window, its queued and further
increments are dropped for the rest of the window and **one** fresh `reset` is
sent when the window ends. A client that reads slower than the stream produces
gets the same treatment, so it receives a fresh seed rather than an unbounded
queue.

The stream limits count every stream the server holds, read-only tokens' and
streams still opening included; past either, the open answers
`RESOURCE_EXHAUSTED` with a message naming the limit reached (the per-token
one is checked first). A stream holds its slot from before its backend open
until it ends, however it ends; an open that fails frees its slot, and one
that times out frees it once the backend gives up. A replacement (same
`client_instance_id`, see Request) takes over the slot of the live stream it
replaces, so it is not refused at a limit; a stream that is still opening has
no slot to hand over, and its replacement needs a free one.
A request received before the stream that already holds its
`client_instance_id` is stale: it ends at once (OK, no frame) and changes
neither that stream nor the counts.

### Ending and errors

Errors before the first frame: the session errors above; `UNIMPLEMENTED`
(naming the backend) for a session whose backend has no pane streams;
`FAILED_PRECONDITION` with the reason when the backend's peer lacks what pane
streams need, or for a refused `exclude_connection_id`; `PERMISSION_DENIED`
for the read-only rule; `NOT_FOUND` naming the tab ("no tab N in this
session") for a non-zero `tab_id` the session does not hold or that has
closed, so a client that raced `GetLayout` against a closing tab can tell it
from a failure; `RESOURCE_EXHAUSTED` naming the limit when the server-wide or
the per-token stream limit is reached (see Limits); a terse `INTERNAL` for a
backend failure or an open that timed out.

Once open, the stream ends with OK when the client goes away, when a later
stream with the same `client_instance_id` replaces it (one replaced while it
was still opening ends at once, with no frame), when the excluded
attach ends, or when the backend ends it (a watched tab closed). The session
token is re-validated every 30 s, as on `WatchAgents`, and a revoked token
ends the stream with `UNAUTHENTICATED`. A backend failure ends it with that
failure's status.

| Backend | Answers | How it serves |
|---|---|---|
| zellij | `UNIMPLEMENTED` | An attach already streams the whole composited session. |
| tmux | `UNIMPLEMENTED` | As zellij. |
| herdr | a stream | One `ObserveTerminal` connection per mirrored pane, sized to the pane's own grid; the layout is re-read from `pane.layout` on `layout.updated` and focus events, with a slow safety poll. Needs wire protocol 22, `pane.layout` and the layout subscription, checked when the stream opens; a herdr without them answers `FAILED_PRECONDITION`. |
| rex | a stream | One control connection per stream and one data connection per mirrored block; the layout is re-read from `session.view` on `session_view_changed`, and a block is reseeded when its size changes. A server without the methods the stream needs answers `FAILED_PRECONDITION`. |

On herdr the seed's `rows` are the pane's own (herdr reports them); its `cols`
are worked out from the pane's layout rect and herdr's border, because herdr
reports no column count. They are right while herdr sizes the pane from its
layout, and can be off for a pane whose terminal does not follow its rect (a
pane of a server with no client attached, after a split; a pane last sized by
a direct attach): too wide pads the right edge, too narrow crops it. On rex
every block is sized by its own owner, so a block's seed size can differ from
its rect in the layout event; draw a mirror at its seed size.

## Pane streams: backend facts

Measured on 2026-12-21 against isolated servers, as input for the pane-streams
wire; the contract that rests on them is [Pane streams](#pane-streams).
"Verified" names the version the observation was made on. herdr 0.9.0 was not
checked: the downloaded 0.9.0 binary could not be run in the probe session, so
whether it serves `pane.layout` is unknown, and pane streams on herdr are gated
by a run-time capability check rather than by a version number.

### herdr (verified 0.9.5, wire protocol 22)

- **Concurrent observers.** One process held a writable `AttachTerminal` on one
  pane plus 1, 4, 8 and 16 `ObserveTerminal` connections on 16 other panes,
  then 64 observers on 4 panes (16 per pane). Every observer got `Welcome` and a
  full frame, then live incremental frames; no error, no eviction, and the
  owner's stream and input were unaffected. No limit was reached. A pane can be
  observed by the same process that owns it.
- **Frames.** First `Terminal { full: true }`, then `full: false` cell diffs
  of the rendered screen; a change that leaves the screen identical sends no
  frame. At most about 34 frames/s per pane.
- **Size.** An observer is rendered at its own `TerminalHello`/`Resize` size,
  as a top-left crop (or padding) of the pane's grid; it does not follow the
  pane. An owner's resize or a takeover sends the observer nothing; the
  observer's own `Resize` gets a full frame at the new size. To show the whole
  pane, the observer must be sized to the pane's pty, and herdr reports only
  the rows of it (`pane.get` `scroll.viewport_rows`). The layout `rect` is not
  the pty size: it includes borders, and a pane in a tab that was never shown
  keeps the size it was created with.
- **Endings.** Pane closed: `ServerShutdown { reason: "terminal attach ended:
  terminal <id> not found" }`, and herdr leaves the socket open. Unknown target:
  `Welcome` without error, then `ServerShutdown { reason: "terminal session
  observe failed: terminal target <id> not found" }`. Another owner taking the
  pane: the previous owner gets `"terminal attach taken over"`, observers get
  nothing.
- **Layout.** `pane.layout { pane_id }` returns `workspace_id`, `tab_id`,
  `zoomed`, `area`, `focused_pane_id`, `panes[] { pane_id, focused, rect }` and
  `splits[] { id, direction, ratio, rect }`; a rect is `{ x, y, width, height }`
  in cells of herdr's own tab area (120x40 with no terminal client). A call takes
  about 0.16 ms. `events.subscribe` type `layout.updated` pushes the whole-tab
  snapshot (envelope event name `layout_updated`) on split, close, resize and
  zoom. Focus changes come only as `pane.focused`, `tab.focused` and
  `workspace.focused`. A pty resize by a direct attach emits no event.
- **Borders.** In a tab with several panes a pane's pty is 3 columns and 2
  rows smaller than its layout rect; a tab's only pane is 1 column narrower; a
  zoomed pane takes the tab area with the same border. With a client attached
  herdr resizes every pane's pty to follow its rect; with none, a pane keeps
  the size it was created with. An observer's `Resize` to its current size is
  answered with a full frame.
- **Open cost.** A serial `HerdrBackend::open_attach_with_resume` took about
  250 ms per attach; the raw handshake takes 0.3 to 4 ms.

### rex (verified 1.0.1, API revision 31)

- **Concurrent read-only attaches.** muxrd held one read-write attach plus 1, 4,
  8, 16 and 32 read-only attaches on distinct blocks of one session, one control
  connection per attach, about 9 ms per open; every one was seeded and live and
  the owner was unaffected. One control connection can also carry data
  connections to 8 different blocks at once. A second data connection to the
  same block from the same client is rejected (`already connected to this
  stream`, reject 0x02).
- **Read-only is muxrd's.** rex has no viewer mode: a data connection is an
  output stream, and `terminal.write` succeeds without owning the block. muxrd's
  read-only attach simply never calls `own_block`, `resize` or `write`.
- **Seed and resize.** The relay seeds with `SEED_RESET` plus `format` VT. When
  the owner resizes the block, the stream carries a `resize` message
  `{ cols, rows, owner }`, which the relay consumes, and then whatever the
  program redraws; a read-only attach is not reseeded. Output is always
  formatted for the block's size, and a read-only attach's own resize changes
  nothing. A closed block ends the data connection with status 4000.
- **Layout.** `session_view_changed { revision }` is pushed on split, focus,
  zoom and owner changes, `active_window_changed { window_id }` on a window
  switch, and a per-block `size_changed { columns, rows, owner }` block event on
  a pty resize. None carries geometry: re-read `session.view` (p50 3.3 ms, p95
  7.7 ms, 16 KB for a 36-block session).

### Load with 4 observed panes

Release build, owner plus 4 observers, 10 s windows. Bytes are the total the
4 streams delivered to muxrd; muxrd CPU is the relay process without gRPC.

| workload in each pane | herdr B/s (frames/s per pane) | rex B/s (messages/s per pane) |
|---|---|---|
| idle | 0 | 0 |
| `yes \| head -c 200000` every 1 s | 790 (3) | 1.08 M (35-104) |
| `seq \| head -c 200000` every 1 s | 4.6 K (3) | 0.94 M (4-9) |
| `yes` without pause | 7.3 K (26) | 30.6 M (360-450) |
| `seq` without pause | 55 K (34) | 26.6 M (1050-1300) |

muxrd CPU stayed at or below 0.3% on herdr and reached 10% on rex. herdr
throttles itself to screen diffs; rex forwards every byte the program writes,
so a rex stream needs a byte budget or coalescing in muxrd before it reaches a
phone.

### Caps and byte budget chosen

The pane caps stay at 8 by default and 16 at most. The probe suggested 4 and 8
from the rex numbers, but with a byte budget in place the pane count is not
what drives the cost: the budget is 128 KiB of increments per mirrored pane per
1 s window, so 8 busy rex panes deliver at most about 1 MiB/s, and a busy herdr
pane (about 14 KB/s at most above) never reaches it.
