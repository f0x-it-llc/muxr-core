//! Tests for the herdr pane-stream adapter: the pure grid, view and budget
//! rules, and the whole stream against a fake herdr (JSON-API socket with a
//! live `events.subscribe`, and a wire socket that observes terminals).

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixListener;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use super::*;
use crate::multiplexer::herdr::wire::{RenderEncoding, TerminalFrame};
use crate::multiplexer::{ExcludedAttach, PANE_STREAM_CHANNEL_BOUND};

// ─── Pure rules ───────────────────────────────────────────────────────────────

fn rect(x: u16, y: u16, width: u16, height: u16) -> PaneLayoutRect {
    PaneLayoutRect {
        x,
        y,
        width,
        height,
    }
}

fn layout_of(zoomed: bool, focused: &str, panes: &[(&str, PaneLayoutRect)]) -> PaneLayoutSnapshot {
    PaneLayoutSnapshot {
        workspace_id: "w1".into(),
        tab_id: "w1:t1".into(),
        zoomed,
        area: rect(0, 0, 94, 39),
        focused_pane_id: focused.into(),
        panes: panes
            .iter()
            .map(|(id, r)| PaneLayoutPane {
                pane_id: (*id).into(),
                focused: *id == focused,
                rect: *r,
            })
            .collect(),
        splits: Vec::new(),
    }
}

fn grid(cols: u32, rows: u32) -> PaneGrid {
    PaneGrid { cols, rows }
}

/// The values measured live on herdr 0.9.5 (module docs of `BORDERED_INSET`):
/// a bordered pane loses three columns and two rows, a tab's only pane one
/// column, and a zoomed pane fills the area with the bordered inset.
#[test]
fn pane_grid_applies_herdrs_border_rule() {
    let split = layout_of(
        false,
        "w1:p1",
        &[
            ("w1:p1", rect(0, 0, 47, 39)),
            ("w1:p2", rect(47, 0, 47, 20)),
            ("w1:p3", rect(47, 20, 47, 19)),
        ],
    );
    assert_eq!(pane_grid(&split, &split.panes[0], None), grid(44, 37));
    assert_eq!(pane_grid(&split, &split.panes[1], None), grid(44, 18));
    assert_eq!(pane_grid(&split, &split.panes[2], None), grid(44, 17));

    let sole = layout_of(false, "w1:p4", &[("w1:p4", rect(0, 0, 94, 39))]);
    assert_eq!(pane_grid(&sole, &sole.panes[0], None), grid(93, 39));

    let zoomed = layout_of(
        true,
        "w1:p2",
        &[
            ("w1:p1", rect(0, 0, 47, 39)),
            ("w1:p2", rect(47, 0, 47, 20)),
        ],
    );
    assert_eq!(pane_grid(&zoomed, &zoomed.panes[1], None), grid(91, 37));
    // The hidden pane of a zoomed tab keeps its own rect.
    assert_eq!(pane_grid(&zoomed, &zoomed.panes[0], None), grid(44, 37));
}

/// herdr's `viewport_rows` is the pty's row count and wins over the rect (a
/// direct attach resizes the pty, never the rect); a zero or absent value
/// falls back to the rect, and nothing is ever zero-sized.
#[test]
fn pane_grid_takes_the_rows_from_viewport_rows() {
    let split = layout_of(
        false,
        "w1:p1",
        &[
            ("w1:p1", rect(0, 0, 47, 39)),
            ("w1:p2", rect(47, 0, 47, 20)),
        ],
    );
    assert_eq!(pane_grid(&split, &split.panes[1], Some(30)), grid(44, 30));
    assert_eq!(pane_grid(&split, &split.panes[1], Some(0)), grid(44, 18));
    let tiny = layout_of(
        false,
        "w1:p1",
        &[("w1:p1", rect(0, 0, 2, 1)), ("w1:p2", rect(2, 0, 2, 1))],
    );
    assert_eq!(pane_grid(&tiny, &tiny.panes[0], None), grid(1, 1));
}

fn info(pane_id: &str, terminal_id: &str, tab: &str, rows: u64, title: &str) -> PaneInfo {
    serde_json::from_value(serde_json::json!({
        "pane_id": pane_id, "terminal_id": terminal_id, "workspace_id": "w1",
        "tab_id": tab, "focused": false, "title": title, "agent_status": "idle",
        "scroll": { "offset_from_bottom": 0, "max_offset_from_bottom": 0, "viewport_rows": rows },
        "revision": 1
    }))
    .expect("PaneInfo fixture")
}

/// A view lists every pane with its rect and the tab's focus, mirrors all but
/// the excluded pane up to the cap at each pane's own grid, and lists the rest
/// as unmirrored.
#[test]
fn build_view_lists_every_pane_and_mirrors_all_but_the_excluded_one() {
    let layout = layout_of(
        false,
        "w1:p2",
        &[
            ("w1:p1", rect(0, 0, 47, 39)),
            ("w1:p2", rect(47, 0, 47, 20)),
            ("w1:p3", rect(47, 20, 47, 19)),
        ],
    );
    let infos = vec![
        info("w1:p1", "term-1", "w1:t1", 37, "one"),
        info("w1:p2", "term-2", "w1:t1", 18, "two"),
        info("w1:p3", "term-3", "w1:t1", 17, "three"),
    ];
    let (panes, tabs) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
    let view = build_view(
        &layout,
        &infos,
        &panes,
        &tabs,
        Some(PaneRef::terminal(2)),
        8,
    );
    let ids: Vec<u32> = view.layout.panes.iter().map(|p| p.id).collect();
    assert_eq!(ids, [1, 2, 3]);
    assert_eq!(view.layout.focused_pane_id, Some(2));
    assert_eq!(view.layout.area, Some(grid(94, 39)));
    assert_eq!(view.layout.tab_id, 1);
    assert_eq!(view.layout.panes[2].title, "three");
    assert_eq!(
        (
            view.layout.panes[1].x,
            view.layout.panes[1].cols,
            view.layout.panes[1].rows
        ),
        (47, 47, 20),
        "the listed rect is herdr's, borders included"
    );
    assert!(view.layout.unmirrored_pane_ids.is_empty());
    assert_eq!(
        view.mirrors,
        [
            Mirror {
                pane: 1,
                terminal_id: "term-1".into(),
                grid: grid(44, 37)
            },
            Mirror {
                pane: 3,
                terminal_id: "term-3".into(),
                grid: grid(44, 17)
            },
        ]
    );

    let capped = build_view(&layout, &infos, &panes, &tabs, None, 1);
    assert_eq!(capped.mirrors.len(), 1);
    assert_eq!(capped.layout.unmirrored_pane_ids, [2, 3]);
}

#[test]
fn layout_key_ignores_titles_but_not_geometry_or_focus() {
    let layout = layout_of(false, "w1:p1", &[("w1:p1", rect(0, 0, 10, 10))]);
    let infos = vec![info("w1:p1", "term-1", "w1:t1", 10, "a")];
    let (panes, tabs) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
    let a = build_view(&layout, &infos, &panes, &tabs, None, 8).layout;
    let mut b = a.clone();
    b.panes[0].title = "b".into();
    assert_eq!(layout_key(&a), layout_key(&b));
    b.panes[0].cols = 11;
    assert_ne!(layout_key(&a), layout_key(&b));
    let mut c = a.clone();
    c.focused_pane_id = None;
    assert_ne!(layout_key(&a), layout_key(&c));
}

#[test]
fn budget_admits_up_to_the_budget_per_window_then_refuses() {
    let start = Instant::now();
    let mut budget = Budget::new(start);
    assert!(budget.admit(start, PANE_STREAM_BYTE_BUDGET / 2));
    assert!(budget.admit(start, PANE_STREAM_BYTE_BUDGET / 2));
    assert!(!budget.admit(start, 1), "the budget is exhausted");
    let next = start + PANE_STREAM_BUDGET_WINDOW;
    assert_eq!(budget.window_end(), next);
    assert!(budget.admit(next, 1), "a new window starts afresh");
}

// ─── Fake herdr ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
struct FakePane {
    pane_id: String,
    terminal_id: String,
    tab_id: String,
    rect: PaneLayoutRect,
    rows: u64,
    focused: bool,
}

fn fake_pane(n: u32, tab: &str, rect: PaneLayoutRect, rows: u64) -> FakePane {
    FakePane {
        pane_id: format!("w1:p{n}"),
        terminal_id: format!("term-{n}"),
        tab_id: tab.into(),
        rect,
        rows,
        focused: false,
    }
}

/// One observer connection the fake accepted.
struct FakeObserver {
    target: String,
    hello: (u16, u16),
    resizes: Vec<(u16, u16)>,
    write: Arc<Mutex<UnixStream>>,
    closed: Arc<AtomicBool>,
    detached: bool,
}

struct FakeState {
    protocol: u32,
    layout_method: bool,
    reject_subscription: bool,
    area: PaneLayoutRect,
    zoomed: bool,
    panes: Vec<FakePane>,
    focused_tab: String,
    observers: Vec<FakeObserver>,
    subscribers: Vec<UnixStream>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            protocol: 22,
            layout_method: true,
            reject_subscription: false,
            area: rect(0, 0, 120, 40),
            zoomed: false,
            panes: Vec::new(),
            focused_tab: "w1:t1".into(),
            observers: Vec::new(),
            subscribers: Vec::new(),
        }
    }
}

struct FakeHerdr {
    api: PathBuf,
    wire: PathBuf,
    state: Arc<Mutex<FakeState>>,
    stop: Arc<AtomicBool>,
}

fn unique_socket(tag: &str) -> PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("mxr_ps_{tag}_{}_{n}.sock", std::process::id()))
}

fn frame_of(msg: &ServerMessage) -> Vec<u8> {
    let payload = bincode::serde::encode_to_vec(msg, bincode::config::standard()).unwrap();
    let mut framed = (payload.len() as u32).to_le_bytes().to_vec();
    framed.extend_from_slice(&payload);
    framed
}

fn read_client<R: Read>(reader: &mut R) -> Option<ClientMessage> {
    let mut len = [0u8; 4];
    reader.read_exact(&mut len).ok()?;
    let mut payload = vec![0u8; u32::from_le_bytes(len) as usize];
    reader.read_exact(&mut payload).ok()?;
    bincode::serde::decode_from_slice(&payload, bincode::config::standard())
        .ok()
        .map(|(m, _)| m)
}

fn terminal(full: bool, cols: u16, rows: u16, bytes: Vec<u8>) -> ServerMessage {
    ServerMessage::Terminal(TerminalFrame {
        seq: 1,
        width: cols,
        height: rows,
        full,
        bytes,
    })
}

/// The bytes the fake sends as a full frame, naming the terminal and size.
fn seed_bytes(target: &str, cols: u16, rows: u16) -> Vec<u8> {
    format!("seed {target} {cols}x{rows}").into_bytes()
}

impl FakeHerdr {
    fn start(state: FakeState) -> Self {
        let fake = Self {
            api: unique_socket("a"),
            wire: unique_socket("w"),
            state: Arc::new(Mutex::new(state)),
            stop: Arc::new(AtomicBool::new(false)),
        };
        let api = UnixListener::bind(&fake.api).unwrap();
        let wire = UnixListener::bind(&fake.wire).unwrap();
        let (state, stop) = (Arc::clone(&fake.state), Arc::clone(&fake.stop));
        std::thread::spawn(move || {
            for conn in api.incoming() {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let Ok(conn) = conn else { return };
                let state = Arc::clone(&state);
                std::thread::spawn(move || serve_api(conn, &state));
            }
        });
        let (state, stop) = (Arc::clone(&fake.state), Arc::clone(&fake.stop));
        std::thread::spawn(move || {
            for conn in wire.incoming() {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let Ok(conn) = conn else { return };
                let state = Arc::clone(&state);
                std::thread::spawn(move || serve_wire(conn, &state));
            }
        });
        fake
    }

    fn control(&self) -> Arc<HerdrControl> {
        Arc::new(HerdrControl::new(
            self.api.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ))
    }

    fn with<R>(&self, f: impl FnOnce(&mut FakeState) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }

    /// Push one event line to every live subscription.
    fn push_event(&self, event: &str) {
        let line = format!("{{\"data\":{{\"type\":\"{event}\"}},\"event\":\"{event}\"}}\n");
        self.with(|s| {
            for sub in &mut s.subscribers {
                let _ = sub.write_all(line.as_bytes());
            }
        });
    }

    /// Send `msg` on every open observer of `target`.
    fn send_to(&self, target: &str, msg: &ServerMessage) {
        let bytes = frame_of(msg);
        self.with(|s| {
            for o in s.observers.iter().filter(|o| o.target == target) {
                if !o.closed.load(Ordering::SeqCst) {
                    let _ = o.write.lock().unwrap().write_all(&bytes);
                }
            }
        });
    }

    fn open_targets(&self) -> Vec<String> {
        let mut targets: Vec<String> = self.with(|s| {
            s.observers
                .iter()
                .filter(|o| !o.closed.load(Ordering::SeqCst))
                .map(|o| o.target.clone())
                .collect()
        });
        targets.sort();
        targets
    }

    fn wait_for(&self, what: &str, cond: impl Fn(&FakeState) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if cond(&self.state.lock().unwrap()) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for {what}");
    }
}

impl Drop for FakeHerdr {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = UnixStream::connect(&self.api);
        let _ = UnixStream::connect(&self.wire);
        let _ = std::fs::remove_file(&self.api);
        let _ = std::fs::remove_file(&self.wire);
    }
}

fn pane_json(p: &FakePane) -> serde_json::Value {
    serde_json::json!({
        "pane_id": p.pane_id, "terminal_id": p.terminal_id, "workspace_id": "w1",
        "tab_id": p.tab_id, "focused": p.focused, "agent_status": "idle",
        "scroll": { "offset_from_bottom": 0, "max_offset_from_bottom": 0, "viewport_rows": p.rows },
        "revision": 1
    })
}

fn layout_json(s: &FakeState, tab: &str) -> serde_json::Value {
    let panes: Vec<&FakePane> = s.panes.iter().filter(|p| p.tab_id == tab).collect();
    let focused = panes
        .iter()
        .find(|p| p.focused)
        .or(panes.first())
        .map(|p| p.pane_id.clone())
        .unwrap_or_default();
    let r = |r: PaneLayoutRect| serde_json::json!({ "x": r.x, "y": r.y, "width": r.width, "height": r.height });
    serde_json::json!({
        "type": "pane_layout",
        "layout": {
            "workspace_id": "w1", "tab_id": tab, "zoomed": s.zoomed, "area": r(s.area),
            "focused_pane_id": focused,
            "panes": panes.iter().map(|p| serde_json::json!({
                "pane_id": p.pane_id, "focused": p.pane_id == focused, "rect": r(p.rect)
            })).collect::<Vec<_>>(),
            "splits": []
        }
    })
}

fn serve_api(conn: UnixStream, state: &Mutex<FakeState>) {
    let mut line = String::new();
    if BufReader::new(&conn).read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let Ok(req) = serde_json::from_str::<serde_json::Value>(line.trim_end()) else {
        return;
    };
    let id = req["id"].as_str().unwrap_or("x").to_owned();
    let method = req["method"].as_str().unwrap_or_default();
    let error = |code: &str, message: &str| serde_json::json!({ "id": id, "error": { "code": code, "message": message } });
    let mut s = state.lock().unwrap();
    let answer = match method {
        "ping" => serde_json::json!({ "id": id, "result": {
            "type": "pong", "version": "0.9.5-fake", "protocol": s.protocol } }),
        "pane.list" => serde_json::json!({ "id": id, "result": {
            "type": "pane_list", "panes": s.panes.iter().map(pane_json).collect::<Vec<_>>() } }),
        "pane.layout" if !s.layout_method => error(
            "invalid_request",
            "invalid request: unknown variant `pane.layout`",
        ),
        "pane.layout" => match req["params"]["pane_id"].as_str() {
            None => {
                let tab = s.focused_tab.clone();
                serde_json::json!({ "id": id, "result": layout_json(&s, &tab) })
            }
            Some(pane) => match s.panes.iter().find(|p| p.pane_id == pane) {
                Some(p) => {
                    let tab = p.tab_id.clone();
                    serde_json::json!({ "id": id, "result": layout_json(&s, &tab) })
                }
                None => error("pane_not_found", "pane not found"),
            },
        },
        "events.subscribe" if s.reject_subscription => error(
            "invalid_request",
            "invalid request: unknown variant `layout.updated`",
        ),
        "events.subscribe" => {
            let ack = serde_json::json!({ "id": id, "result": { "type": "subscription_started" } });
            let mut conn = conn;
            let _ = conn.write_all(format!("{ack}\n").as_bytes());
            s.subscribers.push(conn);
            return;
        }
        _ => error("invalid_request", "unscripted"),
    };
    drop(s);
    let _ = (&conn).write_all(format!("{answer}\n").as_bytes());
}

fn serve_wire(mut conn: UnixStream, state: &Mutex<FakeState>) {
    let Some(ClientMessage::TerminalHello {
        version,
        cols,
        rows,
        ..
    }) = read_client(&mut conn)
    else {
        return;
    };
    let welcome = ServerMessage::Welcome {
        version,
        encoding: RenderEncoding::TerminalAnsi,
        error: None,
    };
    if conn.write_all(&frame_of(&welcome)).is_err() {
        return;
    }
    let Some(ClientMessage::ObserveTerminal { target }) = read_client(&mut conn) else {
        return;
    };
    let write = Arc::new(Mutex::new(conn.try_clone().unwrap()));
    let closed = Arc::new(AtomicBool::new(false));
    let index = {
        let mut s = state.lock().unwrap();
        let known = s.panes.iter().any(|p| p.terminal_id == target);
        let first = if known {
            terminal(true, cols, rows, seed_bytes(&target, cols, rows))
        } else {
            ServerMessage::ServerShutdown {
                reason: Some(format!(
                    "terminal session observe failed: terminal target {target} not found"
                )),
            }
        };
        let _ = write.lock().unwrap().write_all(&frame_of(&first));
        s.observers.push(FakeObserver {
            target: target.clone(),
            hello: (cols, rows),
            resizes: Vec::new(),
            write: Arc::clone(&write),
            closed: Arc::clone(&closed),
            detached: false,
        });
        s.observers.len() - 1
    };
    while let Some(msg) = read_client(&mut conn) {
        match msg {
            ClientMessage::Resize { cols, rows, .. } => {
                state.lock().unwrap().observers[index]
                    .resizes
                    .push((cols, rows));
                let full = terminal(true, cols, rows, seed_bytes(&target, cols, rows));
                let _ = write.lock().unwrap().write_all(&frame_of(&full));
            }
            ClientMessage::Detach => state.lock().unwrap().observers[index].detached = true,
            _ => {}
        }
    }
    closed.store(true, Ordering::SeqCst);
}

// ─── Stream harness ───────────────────────────────────────────────────────────

/// Three panes in tab `w1:t1`, as herdr lays out a right split then a down
/// split of the right half, every pty following its rect.
fn three_panes() -> FakeState {
    FakeState {
        panes: vec![
            FakePane {
                focused: true,
                ..fake_pane(1, "w1:t1", rect(0, 0, 60, 40), 38)
            },
            fake_pane(2, "w1:t1", rect(60, 0, 60, 20), 18),
            fake_pane(3, "w1:t1", rect(60, 20, 60, 20), 18),
        ],
        ..FakeState::default()
    }
}

struct Opened {
    stream: PaneStream,
    stats: Arc<StreamStats>,
    exclude: Option<watch::Sender<Option<PaneRef>>>,
}

/// Open a stream against `fake` on the blocking pool, as the gRPC layer does.
/// The registry first sees the panes in order, so `w1:pN` is pane `N`.
async fn open_stream(
    fake: &FakeHerdr,
    tab: PaneStreamTab,
    excluded: Option<u32>,
    max_panes: usize,
) -> Result<Opened, PaneStreamError> {
    let control = fake.control();
    for p in fake.with(|s| s.panes.clone()) {
        control
            .pane_registry()
            .assign_or_get(&p.pane_id, &p.terminal_id);
    }
    control.tab_registry().assign_or_get("w1:t1");
    let (exclude_tx, exclude) = match excluded {
        Some(id) => {
            let (tx, rx) = watch::channel(Some(PaneRef::terminal(id)));
            (Some(tx), Some(ExcludedAttach { pane: rx }))
        }
        None => (None, None),
    };
    let stats = Arc::new(StreamStats::default());
    let req = PaneStreamRequest {
        session: HERDR_SESSION.into(),
        tab,
        max_panes,
        exclude,
        read_only: false,
    };
    let wire = fake.wire.clone();
    let open_stats = Arc::clone(&stats);
    let stream =
        tokio::task::spawn_blocking(move || open_with_stats(control, wire, req, open_stats))
            .await
            .unwrap()?;
    Ok(Opened {
        stream,
        stats,
        exclude: exclude_tx,
    })
}

const WAIT: Duration = Duration::from_secs(5);

async fn next(stream: &mut PaneStream) -> PaneStreamItem {
    tokio::time::timeout(WAIT, stream.recv())
        .await
        .expect("an item within the wait")
        .expect("the stream is still open")
}

fn expect_layout(item: PaneStreamItem) -> PaneStreamLayout {
    match item {
        PaneStreamItem::Layout(layout) => layout,
        other => panic!("expected a layout, got {other:?}"),
    }
}

/// Collect seeds until one has arrived for each of `panes`; increments in
/// between are allowed, anything else fails.
async fn seeds_for(stream: &mut PaneStream, panes: &[u32]) -> HashMap<u32, PaneStreamRender> {
    let mut seeds = HashMap::new();
    while panes.iter().any(|p| !seeds.contains_key(p)) {
        match next(stream).await {
            PaneStreamItem::Render(r) if r.seed.is_some() => {
                assert!(panes.contains(&r.pane_id), "unexpected seed {r:?}");
                seeds.insert(r.pane_id, r);
            }
            PaneStreamItem::Render(r) => {
                assert!(
                    seeds.contains_key(&r.pane_id),
                    "an increment before its pane's seed: {r:?}"
                );
            }
            other => panic!("expected seeds, got {other:?}"),
        }
    }
    seeds
}

async fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

// ─── Stream tests ─────────────────────────────────────────────────────────────

/// N panes, one of them the caller's attach: the stream lists all N, opens
/// exactly N-1 observers (none for the excluded pane), each at its pane's own
/// grid, and seeds each before any increment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observes_every_pane_but_the_excluded_one_at_its_own_grid() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(2), 8)
        .await
        .unwrap();

    let layout = expect_layout(next(&mut opened.stream).await);
    let ids: Vec<u32> = layout.panes.iter().map(|p| p.id).collect();
    assert_eq!(ids, [1, 2, 3], "the excluded pane is listed");
    assert_eq!(layout.focused_pane_id, Some(1));
    assert_eq!(layout.area, Some(grid(120, 40)));

    let seeds = seeds_for(&mut opened.stream, &[1, 3]).await;
    assert_eq!(seeds[&1].seed, Some(grid(57, 38)));
    assert_eq!(seeds[&1].data, seed_bytes("term-1", 57, 38));
    assert_eq!(seeds[&3].seed, Some(grid(57, 18)));
    assert_eq!(fake.open_targets(), ["term-1", "term-3"]);
    fake.with(|s| {
        for o in &s.observers {
            let expected = if o.target == "term-1" {
                (57, 38)
            } else {
                (57, 18)
            };
            assert_eq!(o.hello, expected, "{} opens at its pane's grid", o.target);
        }
    });

    // Increments flow once seeded.
    fake.send_to("term-3", &terminal(false, 57, 18, b"hello".to_vec()));
    match next(&mut opened.stream).await {
        PaneStreamItem::Render(r) => {
            assert_eq!(
                (r.pane_id, r.seed, r.data.as_slice()),
                (3, None, &b"hello"[..])
            );
        }
        other => panic!("expected an increment, got {other:?}"),
    }
}

/// The caller's attach moves from pane 2 to pane 1 (a FocusPane): pane 1's
/// observer goes (gone), one layout announces the swap, and pane 2 is observed
/// and seeded — never both unmirrored nor both observed past that layout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_focus_move_swaps_the_excluded_and_a_mirrored_pane() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(2), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[1, 3]).await;

    opened
        .exclude
        .as_ref()
        .unwrap()
        .send(Some(PaneRef::terminal(1)))
        .unwrap();
    match next(&mut opened.stream).await {
        PaneStreamItem::Gone { pane_id } => assert_eq!(pane_id, 1),
        other => panic!("expected pane 1 gone first, got {other:?}"),
    }
    let layout = expect_layout(next(&mut opened.stream).await);
    assert_eq!(layout.panes.len(), 3);
    let seeds = seeds_for(&mut opened.stream, &[2]).await;
    assert_eq!(seeds[&2].seed, Some(grid(57, 18)));
    let deadline = Instant::now() + WAIT;
    while fake.open_targets() != ["term-2", "term-3"] && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fake.open_targets(), ["term-2", "term-3"]);
    fake.with(|s| {
        let released = s.observers.iter().find(|o| o.target == "term-1").unwrap();
        assert!(released.detached, "the released observer detaches");
    });
}

/// A pane's grid changes (a direct attach resized its pty, a split moved its
/// rect): the observer gets its OWN resize and the next render is a seed at the
/// new grid. The layout follows the rect change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grid_change_reseeds_the_pane_at_its_new_size() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;

    // Rows only (no rect change, so no event): the safety poll finds it.
    fake.with(|s| s.panes[2].rows = 25);
    let seeds = seeds_for(&mut opened.stream, &[3]).await;
    assert_eq!(seeds[&3].seed, Some(grid(57, 25)));
    assert_eq!(seeds[&3].data, seed_bytes("term-3", 57, 25));

    // A rect change pushed as a layout event: a new layout, then the seed.
    fake.with(|s| {
        s.panes[1].rect = rect(60, 0, 40, 20);
        s.panes[1].rows = 18;
    });
    fake.push_event("layout_updated");
    let layout = expect_layout(next(&mut opened.stream).await);
    assert_eq!(layout.panes[1].cols, 40);
    let seeds = seeds_for(&mut opened.stream, &[2]).await;
    assert_eq!(seeds[&2].seed, Some(grid(37, 18)));
    fake.with(|s| {
        let o2 = s.observers.iter().find(|o| o.target == "term-2").unwrap();
        assert_eq!(o2.resizes, [(37, 18)], "only the observer is resized");
        let o3 = s.observers.iter().find(|o| o.target == "term-3").unwrap();
        assert_eq!(o3.resizes, [(57, 25)]);
    });
}

/// Over the byte budget a pane's increments are dropped for the rest of the
/// window and ONE fresh seed follows when the window ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn over_budget_increments_are_dropped_then_one_seed_follows() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;

    let chunk = vec![b'x'; PANE_STREAM_BYTE_BUDGET / 4];
    for _ in 0..8 {
        fake.send_to("term-2", &terminal(false, 57, 18, chunk.clone()));
    }
    let mut forwarded = 0usize;
    let mut seeds = 0usize;
    let deadline = Instant::now() + PANE_STREAM_BUDGET_WINDOW * 3;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(200), opened.stream.recv()).await {
            Ok(Some(PaneStreamItem::Render(r))) if r.pane_id == 2 => {
                if r.seed.is_some() {
                    seeds += 1;
                } else {
                    assert_eq!(seeds, 0, "no increment after the fresh seed was sent");
                    forwarded += r.data.len();
                }
            }
            Ok(Some(other)) => panic!("unexpected {other:?}"),
            Ok(None) => panic!("the stream ended"),
            Err(_) => {}
        }
    }
    assert_eq!(
        forwarded, PANE_STREAM_BYTE_BUDGET,
        "exactly the budget passes"
    );
    assert_eq!(seeds, 1, "one fresh seed after the window");
    fake.with(|s| {
        let o2 = s.observers.iter().find(|o| o.target == "term-2").unwrap();
        assert_eq!(o2.resizes, [(57, 18)], "the reseed is a same-size resize");
    });
}

/// A consumer that stops reading: the channel fills, the pane's increments are
/// dropped and, once the consumer drains, it gets ONE seed carrying the latest
/// state rather than the backlog.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_consumer_gets_a_coalesced_seed_not_a_backlog() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;

    // Not reading: 200 small increments against a 64-item channel.
    for i in 0..200u32 {
        fake.send_to(
            "term-2",
            &terminal(false, 57, 18, format!("<{i}>").into_bytes()),
        );
    }
    tokio::time::sleep(PANE_STREAM_BUDGET_WINDOW + Duration::from_millis(500)).await;
    let mut increments = 0;
    let mut seeds = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(400), opened.stream.recv()).await {
            Ok(Some(PaneStreamItem::Render(r))) if r.seed.is_some() => seeds.push(r),
            Ok(Some(PaneStreamItem::Render(_))) => {
                assert!(seeds.is_empty(), "no increment after the fresh seed");
                increments += 1;
            }
            Ok(other) => panic!("unexpected {other:?}"),
            Err(_) => break,
        }
    }
    assert!(
        increments <= PANE_STREAM_CHANNEL_BOUND,
        "{increments} queued"
    );
    assert!(increments < 200, "the backlog was cut");
    assert_eq!(seeds.len(), 1, "one seed after the stall: {seeds:?}");
    assert_eq!(seeds[0].pane_id, 2);
}

/// herdr closes a mirrored pane: its observer gets `ServerShutdown` and herdr
/// leaves the socket open, so the adapter closes it, reports the pane gone and
/// then sends the layout without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_pane_is_gone_then_dropped_from_the_layout() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;

    fake.with(|s| s.panes.retain(|p| p.pane_id != "w1:p3"));
    fake.send_to(
        "term-3",
        &ServerMessage::ServerShutdown {
            reason: Some("terminal attach ended: terminal term-3 not found".into()),
        },
    );
    fake.push_event("pane_closed");
    match next(&mut opened.stream).await {
        PaneStreamItem::Gone { pane_id } => assert_eq!(pane_id, 3),
        other => panic!("expected pane 3 gone, got {other:?}"),
    }
    let layout = expect_layout(next(&mut opened.stream).await);
    let ids: Vec<u32> = layout.panes.iter().map(|p| p.id).collect();
    assert_eq!(ids, [1, 2]);
    fake.wait_for("the closed pane's observer to be closed", |s| {
        s.observers
            .iter()
            .find(|o| o.target == "term-3")
            .is_some_and(|o| o.closed.load(Ordering::SeqCst))
    });
}

/// `max_panes` caps the observers in layout order; the rest are listed as
/// unmirrored and never observed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn panes_over_the_cap_are_listed_unmirrored() {
    let mut state = three_panes();
    state
        .panes
        .push(fake_pane(4, "w1:t1", rect(0, 40, 10, 10), 8));
    let fake = FakeHerdr::start(state);
    let mut opened = open_stream(&fake, PaneStreamTab::Active, None, 2)
        .await
        .unwrap();
    let layout = expect_layout(next(&mut opened.stream).await);
    assert_eq!(layout.unmirrored_pane_ids, [3, 4]);
    seeds_for(&mut opened.stream, &[1, 2]).await;
    assert_eq!(fake.open_targets(), ["term-1", "term-2"]);
}

/// Dropping the stream is the cancel: every observer and the subscription are
/// closed and every thread the stream started has finished, promptly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_stream_closes_every_connection_and_thread() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::Active, None, 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[1, 2, 3]).await;
    let stats = Arc::clone(&opened.stats);
    // Coordinator, three observer readers, the subscription reader.
    assert_eq!(stats.threads(), 5);
    assert_eq!(stats.connections(), 4);
    assert_eq!(stats.observers_opened(), 3);

    let dropped = Instant::now();
    drop(opened);
    wait_until("every thread to finish", || stats.threads() == 0).await;
    assert_eq!(stats.connections(), 0);
    assert!(
        dropped.elapsed() < Duration::from_secs(1),
        "teardown took {:?}",
        dropped.elapsed()
    );
    fake.wait_for("every observer to be closed", |s| {
        s.observers
            .iter()
            .all(|o| o.closed.load(Ordering::SeqCst) && o.detached)
    });
}

/// A fixed tab that closes ends the stream (the adapter drops its sender).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watched_fixed_tab_that_closes_ends_the_stream() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::Fixed(1), None, 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[1, 2, 3]).await;
    fake.with(|s| s.panes.clear());
    fake.push_event("tab_closed");
    let ended = tokio::time::timeout(WAIT, async {
        while opened.stream.recv().await.is_some() {}
    })
    .await;
    assert!(ended.is_ok(), "the stream ends");
    let stats = Arc::clone(&opened.stats);
    wait_until("every thread to finish", || stats.threads() == 0).await;
}

/// Run-time gating answers `Unavailable` (never by a version number) when the
/// peer lacks wire protocol 22, the `pane.layout` method, or the layout
/// subscription; a session other than herdr's one is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_without_what_pane_streams_need_is_unavailable() {
    for (label, state) in [
        (
            "no pane.layout",
            FakeState {
                layout_method: false,
                ..three_panes()
            },
        ),
        (
            "protocol 21",
            FakeState {
                protocol: 21,
                ..three_panes()
            },
        ),
        (
            "no layout subscription",
            FakeState {
                reject_subscription: true,
                ..three_panes()
            },
        ),
    ] {
        let fake = FakeHerdr::start(state);
        match open_stream(&fake, PaneStreamTab::Active, None, 8).await {
            Err(PaneStreamError::Unavailable(why)) => println!("{label}: {why}"),
            Err(other) => panic!("{label}: expected Unavailable, got {other:?}"),
            Ok(_) => panic!("{label}: expected Unavailable, got a stream"),
        }
        assert!(
            fake.with(|s| s.observers.is_empty()),
            "{label}: nothing observed"
        );
    }

    let fake = FakeHerdr::start(three_panes());
    let control = fake.control();
    let wire = fake.wire.clone();
    let refused = tokio::task::spawn_blocking(move || {
        open(
            control,
            wire,
            PaneStreamRequest {
                session: "not-herdr".into(),
                tab: PaneStreamTab::Active,
                max_panes: 8,
                exclude: None,
                read_only: false,
            },
        )
    })
    .await
    .unwrap();
    match refused {
        Err(PaneStreamError::Failed(e)) => assert!(UnknownSession::in_chain(&e), "{e:#}"),
        other => panic!("expected an unknown session, got {:?}", other.map(|_| ())),
    }
}

/// A control over `fake` whose registries know its panes (`w1:pN` is pane `N`)
/// and tab `w1:t1` (tab 1), as [`open_stream`] sets them up.
fn registered_control(fake: &FakeHerdr) -> Arc<HerdrControl> {
    let control = fake.control();
    for p in fake.with(|s| s.panes.clone()) {
        control
            .pane_registry()
            .assign_or_get(&p.pane_id, &p.terminal_id);
    }
    control.tab_registry().assign_or_get("w1:t1");
    control
}

/// Items until `done` accepts one (included).
async fn until(
    stream: &mut PaneStream,
    mut done: impl FnMut(&PaneStreamItem) -> bool,
) -> Vec<PaneStreamItem> {
    let mut seen = Vec::new();
    loop {
        let item = next(stream).await;
        let stop = done(&item);
        seen.push(item);
        if stop {
            return seen;
        }
    }
}

/// A fixed tab the session does not hold, and one herdr has closed (the
/// registry still knows it, herdr lists no pane in it), are both refused at
/// open as unknown tabs naming the tab, and nothing is observed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_or_closed_fixed_tab_at_open_is_an_unknown_tab() {
    let fake = FakeHerdr::start(three_panes());
    match open_stream(&fake, PaneStreamTab::Fixed(99), None, 8).await {
        Err(PaneStreamError::UnknownTab(99)) => {}
        Err(other) => panic!("expected UnknownTab(99), got {other:?}"),
        Ok(_) => panic!("expected UnknownTab(99), got a stream"),
    }

    let control = registered_control(&fake);
    let closed = control.tab_registry().assign_or_get("w1:t2");
    let wire = fake.wire.clone();
    let refused = tokio::task::spawn_blocking(move || {
        open(
            control,
            wire,
            PaneStreamRequest {
                session: HERDR_SESSION.into(),
                tab: PaneStreamTab::Fixed(closed),
                max_panes: 8,
                exclude: None,
                read_only: false,
            },
        )
    })
    .await
    .unwrap();
    match refused {
        Err(PaneStreamError::UnknownTab(tab)) => assert_eq!(tab, closed),
        Err(other) => panic!("expected UnknownTab({closed}), got {other:?}"),
        Ok(_) => panic!("expected UnknownTab({closed}), got a stream"),
    }
    assert!(fake.with(|s| s.observers.is_empty()), "nothing observed");
}

/// The layout key holds the excluded pane the view was built with: a move
/// published between a read and its apply still re-sends the layout on the
/// refresh that move triggers (with three panes and no cap the layout itself
/// is the same either way, so only the key's excluded pane tells them apart).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_published_between_a_read_and_its_apply_still_sends_a_layout() {
    let fake = FakeHerdr::start(three_panes());
    let control = registered_control(&fake);
    let wire = fake.wire.clone();
    let (exclude_tx, exclude_rx) = watch::channel(Some(PaneRef::terminal(1)));
    let (tx, _stream, reseeds) = pane_stream_channel();
    let (inbox_tx, _inbox) = mpsc::channel();
    tokio::task::spawn_blocking(move || {
        let mut coordinator = Coordinator::new(Parts {
            control,
            wire,
            protocol: 22,
            target: Target::FollowAttach,
            cap: 8,
            excluded: Some(exclude_rx),
            tx,
            reseeds,
            inbox_tx,
            stats: Arc::default(),
        });
        let read = coordinator.read().expect("the first read");
        // The attach moves to pane 2 after the read, before its apply.
        exclude_tx.send(Some(PaneRef::terminal(2))).unwrap();
        assert_eq!(coordinator.apply(read, Instant::now()), Flow::Continue);
        assert!(
            matches!(coordinator.outbox.back(), Some(PaneStreamItem::Layout(_))),
            "the first layout"
        );
        coordinator.outbox.clear();

        // The refresh the move triggers: pane 2 leaves the mirror set and the
        // layout is sent again.
        assert_eq!(coordinator.refresh(Instant::now()), Flow::Continue);
        let outbox: Vec<&PaneStreamItem> = coordinator.outbox.iter().collect();
        assert!(
            matches!(
                outbox[..],
                [
                    PaneStreamItem::Gone { pane_id: 2 },
                    PaneStreamItem::Layout(_)
                ]
            ),
            "{outbox:?}"
        );
    })
    .await
    .unwrap();
}

/// The attach moves to pane 2 and back faster than the coordinator reads the
/// layout, while the gRPC layer drops a render of pane 2 and asks for its
/// reseed. Whatever the coordinator saw of the move, pane 2 gets a fresh seed
/// (a full frame asked of herdr), and its increments follow that seed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_there_and_back_move_ends_with_a_fresh_seed_for_the_briefly_excluded_pane() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;

    let exclude = opened.exclude.as_ref().unwrap();
    exclude.send(Some(PaneRef::terminal(2))).unwrap();
    exclude.send(Some(PaneRef::terminal(1))).unwrap();
    opened.stream.request_reseed(2);

    let items = until(
        &mut opened.stream,
        |i| matches!(i, PaneStreamItem::Render(r) if r.pane_id == 2 && r.seed.is_some()),
    )
    .await;
    let Some(PaneStreamItem::Render(seed)) = items.last() else {
        unreachable!()
    };
    assert_eq!(seed.seed, Some(grid(57, 18)));
    fake.wait_for("herdr asked for pane 2's full frame", |s| {
        let term2: Vec<&FakeObserver> = s
            .observers
            .iter()
            .filter(|o| o.target == "term-2")
            .collect();
        // A same-size resize of its observer, or (had the coordinator seen
        // the move) a new observer, which starts with a full frame.
        term2.iter().any(|o| o.resizes == [(57, 18)]) || term2.len() > 1
    });

    // Increments follow the fresh seed.
    fake.send_to("term-2", &terminal(false, 57, 18, b"after".to_vec()));
    until(&mut opened.stream, |i| {
        matches!(i, PaneStreamItem::Render(r)
            if r.pane_id == 2 && r.seed.is_none() && r.data == b"after")
    })
    .await;
}

/// A reseed request for a pane the stream no longer observes, or never did,
/// asks herdr for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reseed_request_for_an_unobserved_pane_asks_for_nothing() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(1), 8)
        .await
        .unwrap();
    expect_layout(next(&mut opened.stream).await);
    seeds_for(&mut opened.stream, &[2, 3]).await;
    opened.stream.request_reseed(1);
    opened.stream.request_reseed(42);
    tokio::time::sleep(TICK * 3).await;
    assert!(
        fake.with(|s| s.observers.iter().all(|o| o.resizes.is_empty())),
        "no full frame was asked for"
    );
}

/// With the excluded attach's pane unknown, a follow-the-attach stream shows
/// nothing (an empty layout) rather than guessing a tab, and observes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_attach_pane_mirrors_nothing() {
    let fake = FakeHerdr::start(three_panes());
    let mut opened = open_stream(&fake, PaneStreamTab::FollowAttach, Some(99), 8)
        .await
        .unwrap();
    let layout = expect_layout(next(&mut opened.stream).await);
    assert_eq!(layout, PaneStreamLayout::default());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(fake.open_targets().is_empty());
}
