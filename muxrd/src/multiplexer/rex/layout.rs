//! `session.view` to the neutral [`LayoutSnapshot`], and the pure layout
//! queries the backend's pane operations need. No I/O: the caller reads the
//! view (and any terminal titles and the grid size) and passes them in.
//!
//! ## Mapping
//! - One tab per window, in view order. `tab_id` from the window registry,
//!   `name` the window label, `active` when it is `active_window_id`.
//! - One pane per block of every layer, back to front, in each layer's layout
//!   order. `id` from the block registry; `title` the block label, else the
//!   terminal title the caller supplies; `is_focused` when it is the window's
//!   `focused_block_id`; `is_floating` when its layer is not of kind `tiled`
//!   (an unknown kind is floating, as the spec says); `is_fullscreen` when it
//!   is the window's `tiled_zoomed_block_id` or `zoomed_block_id`;
//!   `is_plugin` when its creator is not `com.superlogical.terminal`.
//! - `fullscreen_active` when either zoom is set; `floating_panes_visible`
//!   when a floating layer with blocks is not `minimized`.
//!
//! ## Geometry
//! A layout node's `rect` is `[x, y, w, h]` in fractions of the window. Each
//! edge is scaled to the caller's `cols x rows` grid and floored (with a small
//! tolerance for float noise), and a size is the difference of its two
//! scaled edges, so two nodes that share an edge share it exactly: the panes
//! of a layer tile it with no gap and no overlap at any grid size.
//!
//! Rex 1.0.1 reports the nodes of a floating layer in window fractions too
//! (observed: a layer at bounds `[0.1, 0.1, 0.8, 0.8]` has a root node rect of
//! the same value). A floating layer whose root rect is the unit square while
//! its bounds are not is read as layer-relative instead, and its node rects
//! are placed inside `bounds` first.

use std::collections::HashMap;

use crate::multiplexer::types::{
    AgentMark, LayoutSnapshot, PaneSnapshot, ResizeDir, ResizeKind, TabSnapshot,
};

use super::api::{Layer, LayoutNode, Rect, SessionView, Split, Window};
use super::registry::{BlockRegistry, WindowRegistry};

/// The creator of terminal blocks; a block of any other creator is reported
/// as a plugin pane.
pub const TERMINAL_CREATOR: &str = "com.superlogical.terminal";

/// The grid size used when the caller has none.
pub const DEFAULT_GRID: Grid = Grid { cols: 80, rows: 24 };

/// How far one resize step moves a split's ratio.
pub const RESIZE_STEP: f64 = 0.05;
/// The ratio bounds a resize step is clamped to.
pub const RESIZE_MIN: f64 = 0.05;
pub const RESIZE_MAX: f64 = 0.95;

/// Tolerance added before flooring a scaled edge, so `0.6666…6 * 81` and
/// `0.6666…7 * 81` land on the same cell.
const EDGE_EPSILON: f64 = 1e-6;
/// Tolerance for comparing fractions.
const FRACTION_EPSILON: f64 = 1e-9;

/// A character grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grid {
    pub cols: u32,
    pub rows: u32,
}

/// Transcode `view` of `session_id` to a [`LayoutSnapshot`] on `grid`.
///
/// `titles` maps a block id to its terminal title, used when the block has
/// no label. Every window and block seen is registered under `session_id`.
pub fn transcode(
    view: &SessionView,
    session_id: &str,
    grid: Grid,
    titles: &HashMap<String, String>,
    blocks: &BlockRegistry,
    windows: &WindowRegistry,
) -> LayoutSnapshot {
    let mut tabs = Vec::with_capacity(view.windows.len());
    for window in &view.windows {
        let Some(window_id) = window.window_id.as_deref() else {
            continue;
        };
        let tab_id = windows.assign(window_id, session_id);
        let zoomed = |block: &str| {
            window.tiled_zoomed_block_id.as_deref() == Some(block)
                || window.zoomed_block_id.as_deref() == Some(block)
        };
        let mut panes = Vec::new();
        for layer in &window.layers {
            for block in &layer.blocks {
                let Some(block_id) = block.block_id.as_deref() else {
                    continue;
                };
                let title = block
                    .label
                    .as_deref()
                    .filter(|l| !l.is_empty())
                    .map(str::to_owned)
                    .or_else(|| titles.get(block_id).cloned())
                    .unwrap_or_default();
                let rect = layer
                    .layout
                    .as_ref()
                    .and_then(|root| find_leaf(root, block_id))
                    .map(|node| window_rect(layer, node.rect))
                    .unwrap_or_default();
                let cells = scale(rect, grid);
                panes.push(PaneSnapshot {
                    id: blocks.assign(block_id, session_id),
                    title,
                    is_focused: window.focused_block_id.as_deref() == Some(block_id),
                    is_floating: !layer.kind.is_tiled(),
                    exited: false,
                    command: String::new(),
                    cwd: String::new(),
                    x: cells.x,
                    y: cells.y,
                    rows: cells.rows,
                    cols: cells.cols,
                    is_plugin: block.creator_name.as_deref() != Some(TERMINAL_CREATOR),
                    is_fullscreen: zoomed(block_id),
                    agent: None,
                });
            }
        }
        tabs.push(TabSnapshot {
            tab_id,
            position: u32::try_from(tabs.len()).unwrap_or(u32::MAX),
            name: window.label.clone().unwrap_or_default(),
            active: window.window_id.is_some() && window.window_id == view.active_window_id,
            has_bell: false,
            panes_to_hide: 0,
            fullscreen_active: is_set(&window.tiled_zoomed_block_id)
                || is_set(&window.zoomed_block_id),
            floating_panes_visible: window.layers.iter().any(layer_is_visible_floating),
            panes,
        });
    }
    LayoutSnapshot { tabs }
}

fn is_set(id: &Option<String>) -> bool {
    id.as_deref().is_some_and(|s| !s.is_empty())
}

fn layer_is_visible_floating(layer: &Layer) -> bool {
    !layer.kind.is_tiled()
        && !layer.state.as_ref().is_some_and(|s| s.is_minimized())
        && !layer.blocks.is_empty()
}

// ─── Geometry ────────────────────────────────────────────────────────────────

/// A rectangle of grid cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Cells {
    pub x: u32,
    pub y: u32,
    pub cols: u32,
    pub rows: u32,
}

/// Scale a window-fraction rect to `grid`, flooring each edge.
pub fn scale(rect: Rect, grid: Grid) -> Cells {
    let [x, y, w, h] = rect;
    let (x0, x1) = (edge(x, grid.cols), edge(x + w, grid.cols));
    let (y0, y1) = (edge(y, grid.rows), edge(y + h, grid.rows));
    Cells {
        x: x0,
        y: y0,
        cols: x1.saturating_sub(x0),
        rows: y1.saturating_sub(y0),
    }
}

fn edge(fraction: f64, cells: u32) -> u32 {
    let v = (fraction * f64::from(cells) + EDGE_EPSILON).floor();
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= f64::from(cells) {
        cells
    } else {
        // In range and integral: the cast is exact.
        v as u32
    }
}

/// `rect` of a node in `layer`, in window fractions.
fn window_rect(layer: &Layer, rect: Rect) -> Rect {
    if layer.kind.is_tiled() || !is_layer_relative(layer) {
        return rect;
    }
    let [bx, by, bw, bh] = layer.bounds;
    let [x, y, w, h] = rect;
    [bx + x * bw, by + y * bh, w * bw, h * bh]
}

const UNIT: Rect = [0.0, 0.0, 1.0, 1.0];

fn same_rect(a: Rect, b: Rect) -> bool {
    a.iter()
        .zip(b.iter())
        .all(|(p, q)| (p - q).abs() < FRACTION_EPSILON)
}

/// A floating layer whose layout is expressed inside its own bounds rather
/// than in window fractions (see the module docs).
fn is_layer_relative(layer: &Layer) -> bool {
    layer
        .layout
        .as_ref()
        .is_some_and(|root| same_rect(root.rect, UNIT) && !same_rect(layer.bounds, UNIT))
}

// ─── Tree queries ────────────────────────────────────────────────────────────

/// The leaf node holding `block_id`.
pub fn find_leaf<'a>(node: &'a LayoutNode, block_id: &str) -> Option<&'a LayoutNode> {
    if node.block_id.as_deref() == Some(block_id) {
        return Some(node);
    }
    let split = node.split.as_ref()?;
    find_leaf(&split.before, block_id).or_else(|| find_leaf(&split.after, block_id))
}

/// The first block of a subtree in layout order.
fn first_block(node: &LayoutNode) -> Option<&str> {
    if let Some(id) = node.block_id.as_deref() {
        return Some(id);
    }
    let split = node.split.as_ref()?;
    first_block(&split.before).or_else(|| first_block(&split.after))
}

/// The splits from `node` down to the leaf holding `block_id`, outermost
/// first, each with whether the leaf is on its `before` side.
fn path_to<'a>(node: &'a LayoutNode, block_id: &str, path: &mut Vec<(&'a Split, bool)>) -> bool {
    if node.block_id.as_deref() == Some(block_id) {
        return true;
    }
    let Some(split) = node.split.as_deref() else {
        return false;
    };
    path.push((split, true));
    if path_to(&split.before, block_id, path) {
        return true;
    }
    path.pop();
    path.push((split, false));
    if path_to(&split.after, block_id, path) {
        return true;
    }
    path.pop();
    false
}

/// Where a block sits in a view.
#[derive(Debug, Clone, Copy)]
pub struct Placement<'a> {
    pub window: &'a Window,
    pub layer: &'a Layer,
}

/// Find the window and layer that hold `block_id`.
pub fn locate<'a>(view: &'a SessionView, block_id: &str) -> Option<Placement<'a>> {
    view.windows.iter().find_map(|window| {
        window
            .layers
            .iter()
            .find(|layer| {
                layer
                    .blocks
                    .iter()
                    .any(|b| b.block_id.as_deref() == Some(block_id))
            })
            .map(|layer| Placement { window, layer })
    })
}

/// The window `window_id` names in `view`.
pub fn find_window<'a>(view: &'a SessionView, window_id: &str) -> Option<&'a Window> {
    view.windows
        .iter()
        .find(|w| w.window_id.as_deref() == Some(window_id))
}

/// The active window's focused block: the terminal whose size is the grid.
pub fn focused_block(view: &SessionView) -> Option<&str> {
    let active = view.active_window_id.as_deref()?;
    find_window(view, active)?.focused_block_id.as_deref()
}

/// Terminal blocks without a label, whose terminal title names them in a
/// layout instead.
pub fn unlabelled_terminals(view: &SessionView) -> Vec<&str> {
    view.windows
        .iter()
        .flat_map(|w| &w.layers)
        .flat_map(|l| &l.blocks)
        .filter(|b| b.label.as_deref().is_none_or(str::is_empty))
        .filter(|b| b.creator_name.as_deref() == Some(TERMINAL_CREATOR))
        .filter_map(|b| b.block_id.as_deref())
        .collect()
}

/// A terminal block placed in a window of a view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalPlace<'a> {
    pub block: &'a str,
    pub window: &'a str,
    /// The window's label, empty when it has none.
    pub window_label: &'a str,
    /// The block's label, when it has a non-empty one.
    pub label: Option<&'a str>,
    /// Focused in its window, and that window is the active one.
    pub focused: bool,
}

/// Every terminal block placed in `view`, window by window, back to front
/// and in layout order.
pub fn terminal_places(view: &SessionView) -> Vec<TerminalPlace<'_>> {
    let mut places = Vec::new();
    for window in &view.windows {
        let Some(window_id) = window.window_id.as_deref() else {
            continue;
        };
        let active = view.active_window_id.as_deref() == Some(window_id);
        for block in window.layers.iter().flat_map(|l| &l.blocks) {
            let Some(block_id) = block.block_id.as_deref() else {
                continue;
            };
            if block.creator_name.as_deref() != Some(TERMINAL_CREATOR) {
                continue;
            }
            places.push(TerminalPlace {
                block: block_id,
                window: window_id,
                window_label: window.label.as_deref().unwrap_or_default(),
                label: block.label.as_deref().filter(|l| !l.is_empty()),
                focused: active && window.focused_block_id.as_deref() == Some(block_id),
            });
        }
    }
    places
}

/// Set each pane's `agent` from `mark`; plugin panes never carry one.
pub fn stamp_agents(snapshot: &mut LayoutSnapshot, mark: impl Fn(u32) -> Option<AgentMark>) {
    for pane in snapshot.tabs.iter_mut().flat_map(|t| &mut t.panes) {
        pane.agent = if pane.is_plugin { None } else { mark(pane.id) };
    }
}

/// Whether `block_id` is a terminal block placed in `window`.
pub fn is_terminal_in(window: &Window, block_id: &str) -> bool {
    window.layers.iter().flat_map(|l| &l.blocks).any(|b| {
        b.block_id.as_deref() == Some(block_id)
            && b.creator_name.as_deref() == Some(TERMINAL_CREATOR)
    })
}

/// The terminal an attach to `window` shows: its focused block when that is a
/// terminal, else its first terminal block, back to front and in layout
/// order. `None` when the window holds no terminal.
pub fn terminal_target(window: &Window) -> Option<&str> {
    window
        .focused_block_id
        .as_deref()
        .filter(|id| is_terminal_in(window, id))
        .or_else(|| {
            window
                .layers
                .iter()
                .flat_map(|l| &l.blocks)
                .filter(|b| b.creator_name.as_deref() == Some(TERMINAL_CREATOR))
                .find_map(|b| b.block_id.as_deref())
        })
}

/// The block a floating block docks beside when it returns to the layout:
/// the window's focused block when it is in the tiled layer, else the tiled
/// zoomed block, else the tiled layer's first block. `None` when the tiled
/// layer is empty.
pub fn tiled_anchor(window: &Window) -> Option<&str> {
    let tiled = window.layers.iter().find(|l| l.kind.is_tiled())?;
    let in_tiled = |id: &str| {
        tiled
            .blocks
            .iter()
            .any(|b| b.block_id.as_deref() == Some(id))
    };
    window
        .focused_block_id
        .as_deref()
        .filter(|id| in_tiled(id))
        .or_else(|| {
            window
                .tiled_zoomed_block_id
                .as_deref()
                .filter(|id| in_tiled(id))
        })
        .or_else(|| tiled.layout.as_ref().and_then(first_block))
        .or_else(|| tiled.blocks.iter().find_map(|b| b.block_id.as_deref()))
}

/// The arguments of the `session.resize_pane` call one resize step makes.
#[derive(Debug, Clone, PartialEq)]
pub struct ResizePlan {
    /// The split's direction: `true` for a vertical split (top and bottom).
    pub vertical: bool,
    pub before_block_id: String,
    pub after_block_id: String,
    pub ratio: f64,
}

/// Plan one resize step of `block_id` in `layer`.
///
/// With a direction, the split is the nearest one above the block whose
/// border lies on that side of it (a split side by side for left and right,
/// stacked for up and down); with none, the nearest split of either kind.
/// `Increase` grows the block's side by [`RESIZE_STEP`], `Decrease` shrinks
/// it; the ratio is clamped to [`RESIZE_MIN`]..=[`RESIZE_MAX`]. `None` when
/// no split matches (a lone block, or no border on that side).
pub fn plan_resize(
    layer: &Layer,
    block_id: &str,
    kind: ResizeKind,
    dir: Option<ResizeDir>,
) -> Option<ResizePlan> {
    let root = layer.layout.as_ref()?;
    let mut path = Vec::new();
    if !path_to(root, block_id, &mut path) {
        return None;
    }
    path.iter().rev().find_map(|&(split, in_before)| {
        let vertical = split.direction.is_vertical();
        let wanted = match dir {
            None => true,
            Some(ResizeDir::Right) => !vertical && in_before,
            Some(ResizeDir::Left) => !vertical && !in_before,
            Some(ResizeDir::Down) => vertical && in_before,
            Some(ResizeDir::Up) => vertical && !in_before,
        };
        if !wanted {
            return None;
        }
        let grow = matches!(kind, ResizeKind::Increase);
        // `ratio` is the before side's share: growing the before side, or
        // shrinking the after side, raises it.
        let delta = if grow == in_before {
            RESIZE_STEP
        } else {
            -RESIZE_STEP
        };
        let ratio = (split.ratio + delta).clamp(RESIZE_MIN, RESIZE_MAX);
        let (before, after) = if in_before {
            (block_id, first_block(&split.after)?)
        } else {
            (first_block(&split.before)?, block_id)
        };
        Some(ResizePlan {
            vertical,
            before_block_id: before.to_owned(),
            after_block_id: after.to_owned(),
            ratio,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const S: &str = "session:s";

    fn view(v: Value) -> SessionView {
        serde_json::from_value(v).unwrap()
    }

    fn term(id: &str, label: &str) -> Value {
        json!({"block_id": id, "label": label, "creator_name": "com.superlogical.terminal",
               "flavor": "com.superlogical.terminal.shell", "host_id": "h"})
    }

    fn tiled(layout: Value, blocks: Vec<Value>) -> Value {
        json!({"layer_id": "layer:t", "kind": "tiled", "bounds": [0, 0, 1, 1],
               "layout": layout, "blocks": blocks})
    }

    fn one_window(window: Value) -> SessionView {
        view(json!({"revision": 1, "session_id": S, "label": "work",
                    "active_window_id": "window:w", "windows": [window]}))
    }

    fn run(v: &SessionView, grid: Grid) -> LayoutSnapshot {
        transcode(
            v,
            S,
            grid,
            &HashMap::new(),
            &BlockRegistry::new(),
            &WindowRegistry::new(),
        )
    }

    /// Every cell of the grid is covered by exactly one of `panes`.
    fn assert_tiles(panes: &[&PaneSnapshot], grid: Grid) {
        let mut seen = vec![0u8; (grid.cols * grid.rows) as usize];
        for p in panes {
            assert!(
                p.x + p.cols <= grid.cols && p.y + p.rows <= grid.rows,
                "{p:?}"
            );
            for y in p.y..p.y + p.rows {
                for x in p.x..p.x + p.cols {
                    seen[(y * grid.cols + x) as usize] += 1;
                }
            }
        }
        assert!(
            seen.iter().all(|&n| n == 1),
            "gap or overlap: {:?}",
            seen.iter().filter(|&&n| n != 1).count()
        );
    }

    /// The spec's `session.attach` example: one window, one block.
    fn single_block() -> SessionView {
        one_window(json!({
            "window_id": "window:w", "label": "editor", "focused_block_id": "block:1",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "block_id": "block:1"}),
                             vec![term("block:1", "shell")])]
        }))
    }

    /// The spec's `session.view` example: a horizontal split.
    fn horizontal_split() -> SessionView {
        one_window(json!({
            "window_id": "window:w", "label": "editor", "focused_block_id": "block:1",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "split": {
                "split_id": "split:s", "direction": "horizontal", "ratio": 0.5,
                "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:1"},
                "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:2"}}}),
                vec![term("block:1", "shell"), term("block:2", "logs")])]
        }))
    }

    /// Nested splits with thirds, whose fractions do not sum exactly.
    fn nested() -> SessionView {
        let third = 1.0 / 3.0;
        one_window(json!({
            "window_id": "window:w", "label": "dev", "focused_block_id": "block:3",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "split": {
                "split_id": "split:a", "direction": "horizontal", "ratio": third,
                "before": {"rect": [0, 0, third, 1], "block_id": "block:1"},
                "after": {"rect": [third, 0, 1.0 - third, 1], "split": {
                    "split_id": "split:b", "direction": "vertical", "ratio": 0.25,
                    "before": {"rect": [third, 0, 1.0 - third, 0.25], "block_id": "block:2"},
                    "after": {"rect": [third, 0.25, 1.0 - third, 0.75], "split": {
                        "split_id": "split:c", "direction": "horizontal", "ratio": 0.5,
                        "before": {"rect": [third, 0.25, (1.0 - third) / 2.0, 0.75],
                                   "block_id": "block:3"},
                        "after": {"rect": [third + (1.0 - third) / 2.0, 0.25,
                                           (1.0 - third) / 2.0, 0.75], "block_id": "block:4"}
                    }}
                }}}}),
                vec![term("block:1", "a"), term("block:2", "b"), term("block:3", "c"),
                     term("block:4", "d")])]
        }))
    }

    /// Recorded from rex 1.0.1: a tiled split under a floating layer that
    /// holds a vertical split, node rects in window fractions.
    fn with_floating(
        state: Option<&str>,
        zoomed: Option<&str>,
        tiled_zoomed: Option<&str>,
    ) -> SessionView {
        let mut floating = json!({
            "layer_id": "layer:f", "kind": "floating", "bounds": [0.1, 0.1, 0.8, 0.8],
            "layout": {"rect": [0.1, 0.1, 0.8, 0.8], "split": {
                "split_id": "split:f", "direction": "vertical", "ratio": 0.5,
                "before": {"rect": [0.1, 0.1, 0.8, 0.4], "block_id": "block:3"},
                "after": {"rect": [0.1, 0.5, 0.8, 0.4], "block_id": "block:4"}}},
            "blocks": [term("block:3", "shell"), term("block:4", "shell")]
        });
        if let Some(state) = state {
            floating["state"] = json!(state);
        }
        let mut window = json!({
            "window_id": "window:w", "label": "Window c5e48297", "focused_block_id": "block:3",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "split": {
                "split_id": "split:t", "direction": "horizontal", "ratio": 0.5,
                "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:1"},
                "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:2"}}}),
                vec![term("block:1", "shell"), term("block:2", "shell")]), floating]
        });
        if let Some(z) = zoomed {
            window["zoomed_block_id"] = json!(z);
        }
        if let Some(z) = tiled_zoomed {
            window["tiled_zoomed_block_id"] = json!(z);
        }
        one_window(window)
    }

    #[test]
    fn a_single_block_fills_the_grid() {
        let snap = run(&single_block(), DEFAULT_GRID);
        assert_eq!(snap.tabs.len(), 1);
        let tab = &snap.tabs[0];
        assert_eq!(
            (tab.tab_id, tab.position, tab.name.as_str()),
            (1, 0, "editor")
        );
        assert!(tab.active && !tab.fullscreen_active && !tab.floating_panes_visible);
        let p = &tab.panes[0];
        assert_eq!((p.id, p.title.as_str()), (1, "shell"));
        assert!(p.is_focused && !p.is_floating && !p.is_plugin && !p.is_fullscreen);
        assert_eq!((p.x, p.y, p.cols, p.rows), (0, 0, 80, 24));
    }

    #[test]
    fn a_horizontal_split_halves_the_width() {
        let snap = run(&horizontal_split(), Grid { cols: 81, rows: 25 });
        let panes = &snap.tabs[0].panes;
        assert_eq!(panes.len(), 2);
        assert_eq!((panes[0].x, panes[0].cols, panes[0].rows), (0, 40, 25));
        assert_eq!((panes[1].x, panes[1].cols, panes[1].rows), (40, 41, 25));
        assert!(panes[0].is_focused && !panes[1].is_focused);
        assert_eq!(panes[1].title, "logs");
        assert_tiles(
            &panes.iter().collect::<Vec<_>>(),
            Grid { cols: 81, rows: 25 },
        );
    }

    #[test]
    fn nested_splits_tile_odd_grids_exactly() {
        for grid in [
            Grid { cols: 81, rows: 25 },
            Grid { cols: 80, rows: 24 },
            Grid { cols: 7, rows: 3 },
            Grid {
                cols: 211,
                rows: 61,
            },
        ] {
            let snap = run(&nested(), grid);
            let panes: Vec<_> = snap.tabs[0].panes.iter().collect();
            assert_eq!(panes.len(), 4);
            assert_tiles(&panes, grid);
        }
        let snap = run(&nested(), Grid { cols: 81, rows: 25 });
        let p = &snap.tabs[0].panes;
        assert_eq!((p[0].x, p[0].cols), (0, 27));
        assert_eq!((p[1].x, p[1].y, p[1].rows), (27, 0, 6));
        assert_eq!((p[2].y, p[2].x + p[2].cols), (6, p[3].x));
        assert!(p[2].is_focused);
    }

    #[test]
    fn a_floating_layer_is_floating_visible_and_placed_in_window_fractions() {
        let grid = Grid { cols: 81, rows: 25 };
        let snap = run(&with_floating(None, None, None), grid);
        let tab = &snap.tabs[0];
        assert!(tab.floating_panes_visible && !tab.fullscreen_active);
        let p = &tab.panes;
        assert_eq!(p.len(), 4);
        assert!(!p[0].is_floating && !p[1].is_floating);
        assert!(p[2].is_floating && p[3].is_floating);
        assert!(p[2].is_focused);
        assert_tiles(&[&p[0], &p[1]], grid);
        // [0.1, 0.1, 0.8, 0.4] and [0.1, 0.5, 0.8, 0.4] of 81x25.
        assert_eq!((p[2].x, p[2].y, p[2].cols, p[2].rows), (8, 2, 64, 10));
        assert_eq!((p[3].x, p[3].y, p[3].cols, p[3].rows), (8, 12, 64, 10));
    }

    #[test]
    fn a_layer_relative_floating_layout_is_placed_inside_its_bounds() {
        let mut v = with_floating(None, None, None);
        let layer = &mut v.windows[0].layers[1];
        let root = layer.layout.as_mut().unwrap();
        root.rect = UNIT;
        let split = root.split.as_mut().unwrap();
        split.before.rect = [0.0, 0.0, 1.0, 0.5];
        split.after.rect = [0.0, 0.5, 1.0, 0.5];
        let snap = run(&v, Grid { cols: 81, rows: 25 });
        let p = &snap.tabs[0].panes;
        assert_eq!((p[2].x, p[2].y, p[2].cols, p[2].rows), (8, 2, 64, 10));
        assert_eq!((p[3].x, p[3].y, p[3].cols, p[3].rows), (8, 12, 64, 10));
    }

    #[test]
    fn a_minimized_layer_is_not_visible() {
        let snap = run(&with_floating(Some("minimized"), None, None), DEFAULT_GRID);
        assert!(!snap.tabs[0].floating_panes_visible);
        assert!(snap.tabs[0].panes[2].is_floating);
        // An unknown state draws as normal.
        let snap = run(&with_floating(Some("folded"), None, None), DEFAULT_GRID);
        assert!(snap.tabs[0].floating_panes_visible);
    }

    #[test]
    fn an_unknown_layer_kind_is_floating() {
        let mut v = with_floating(None, None, None);
        v.windows[0].layers[1].kind = super::super::api::LayerKind::from_wire("hovering");
        let snap = run(&v, DEFAULT_GRID);
        assert!(snap.tabs[0].panes[3].is_floating);
        assert!(snap.tabs[0].floating_panes_visible);
    }

    #[test]
    fn a_tiled_zoom_marks_its_block_and_the_tab() {
        let snap = run(
            &with_floating(None, Some("block:1"), Some("block:1")),
            DEFAULT_GRID,
        );
        let tab = &snap.tabs[0];
        assert!(tab.fullscreen_active);
        let full: Vec<_> = tab
            .panes
            .iter()
            .filter(|p| p.is_fullscreen)
            .map(|p| p.id)
            .collect();
        assert_eq!(full, [1]);
    }

    #[test]
    fn a_floating_zoom_marks_its_block_and_the_tab() {
        let snap = run(&with_floating(None, Some("block:3"), None), DEFAULT_GRID);
        let tab = &snap.tabs[0];
        assert!(tab.fullscreen_active);
        let full: Vec<_> = tab
            .panes
            .iter()
            .filter(|p| p.is_fullscreen)
            .map(|p| p.id)
            .collect();
        assert_eq!(full, [3]);
        assert!(tab.panes[2].is_floating);
    }

    #[test]
    fn a_non_terminal_block_is_a_plugin_pane_and_titles_fall_back() {
        let v = one_window(json!({
            "window_id": "window:w", "focused_block_id": "block:1",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "split": {
                "split_id": "split:s", "direction": "sideways", "ratio": 0.5,
                "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:1"},
                "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:2"}}}),
                vec![json!({"block_id": "block:1", "creator_name": "com.superlogical.terminal"}),
                     json!({"block_id": "block:2", "label": "fs",
                            "creator_name": "com.superlogical.fs"})])]
        }));
        let titles = HashMap::from([("block:1".to_owned(), "vim README".to_owned())]);
        let snap = transcode(
            &v,
            S,
            DEFAULT_GRID,
            &titles,
            &BlockRegistry::new(),
            &WindowRegistry::new(),
        );
        let tab = &snap.tabs[0];
        assert_eq!(tab.name, "");
        assert_eq!(tab.panes[0].title, "vim README");
        assert!(!tab.panes[0].is_plugin);
        assert!(tab.panes[1].is_plugin);
        assert_eq!(tab.panes[1].title, "fs");
        // The unknown split direction is horizontal: block:1 has a border on
        // its right, none below.
        let layer = &v.windows[0].layers[0];
        let plan = plan_resize(
            layer,
            "block:1",
            ResizeKind::Increase,
            Some(ResizeDir::Right),
        )
        .unwrap();
        assert!(!plan.vertical);
        assert!(
            plan_resize(
                layer,
                "block:1",
                ResizeKind::Increase,
                Some(ResizeDir::Down)
            )
            .is_none()
        );
    }

    #[test]
    fn several_windows_map_to_tabs_in_order() {
        let mut v = horizontal_split();
        let second = json!({
            "window_id": "window:x", "label": "logs", "focused_block_id": "block:9",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "block_id": "block:9"}),
                             vec![term("block:9", "tail")])]
        });
        v.windows.push(serde_json::from_value(second).unwrap());
        v.active_window_id = Some("window:x".into());
        let snap = run(&v, DEFAULT_GRID);
        assert_eq!(snap.tabs.len(), 2);
        assert!(!snap.tabs[0].active && snap.tabs[1].active);
        assert_eq!(
            (snap.tabs[1].position, snap.tabs[1].name.as_str()),
            (1, "logs")
        );
        assert_eq!(focused_block(&v), Some("block:9"));
    }

    #[test]
    fn terminal_places_skip_other_creators_and_mark_the_active_focus() {
        let mut v = one_window(json!({
            "window_id": "window:w", "label": "main", "focused_block_id": "block:1",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "split": {
                "split_id": "split:s", "direction": "horizontal", "ratio": 0.5,
                "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:1"},
                "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:2"}}}),
                vec![json!({"block_id": "block:1", "creator_name": "com.superlogical.terminal"}),
                     json!({"block_id": "block:2", "label": "fs",
                            "creator_name": "com.superlogical.fs"})])]
        }));
        let second = json!({
            "window_id": "window:x", "focused_block_id": "block:9",
            "layers": [tiled(json!({"rect": [0, 0, 1, 1], "block_id": "block:9"}),
                             vec![term("block:9", "tail")])]
        });
        v.windows.push(serde_json::from_value(second).unwrap());
        let places = terminal_places(&v);
        assert_eq!(
            places,
            [
                TerminalPlace {
                    block: "block:1",
                    window: "window:w",
                    window_label: "main",
                    label: None,
                    focused: true,
                },
                TerminalPlace {
                    block: "block:9",
                    window: "window:x",
                    window_label: "",
                    label: Some("tail"),
                    focused: false,
                },
            ]
        );

        let blocks = BlockRegistry::new();
        let mut snap = transcode(
            &v,
            S,
            DEFAULT_GRID,
            &HashMap::new(),
            &blocks,
            &WindowRegistry::new(),
        );
        let one = blocks.pane_of("block:1").unwrap();
        let fs = blocks.pane_of("block:2").unwrap();
        stamp_agents(&mut snap, |pane| {
            (pane == one || pane == fs).then(|| AgentMark {
                kind: "claude".into(),
                name: None,
                status: crate::multiplexer::types::AgentStatus::Working,
                state_since_unix_s: 0,
            })
        });
        let panes: Vec<_> = snap.tabs.iter().flat_map(|t| &t.panes).collect();
        assert_eq!(panes[0].agent.as_ref().unwrap().kind, "claude");
        assert!(panes[1].agent.is_none(), "a plugin pane carries no agent");
        assert!(panes[2].agent.is_none());
    }

    #[test]
    fn ids_are_stable_across_transcodes_and_never_collide() {
        let blocks = BlockRegistry::new();
        let windows = WindowRegistry::new();
        let first = transcode(
            &nested(),
            S,
            DEFAULT_GRID,
            &HashMap::new(),
            &blocks,
            &windows,
        );
        // A second session's blocks get fresh ids; the first keeps its own.
        let other = transcode(
            &horizontal_split_with_ids("block:x1", "block:x2", "window:x"),
            "session:t",
            DEFAULT_GRID,
            &HashMap::new(),
            &blocks,
            &windows,
        );
        let again = transcode(
            &nested(),
            S,
            DEFAULT_GRID,
            &HashMap::new(),
            &blocks,
            &windows,
        );
        assert_eq!(first, again);
        let ids = |s: &LayoutSnapshot| s.tabs[0].panes.iter().map(|p| p.id).collect::<Vec<_>>();
        assert_eq!(ids(&first), [1, 2, 3, 4]);
        assert_eq!(ids(&other), [5, 6]);
        assert_ne!(first.tabs[0].tab_id, other.tabs[0].tab_id);
        assert_eq!(
            blocks.lookup(5).unwrap(),
            ("block:x1".into(), "session:t".into())
        );
    }

    fn horizontal_split_with_ids(a: &str, b: &str, w: &str) -> SessionView {
        view(json!({
            "active_window_id": w,
            "windows": [{"window_id": w, "layers": [tiled(json!({"rect": [0, 0, 1, 1],
                "split": {"direction": "horizontal", "ratio": 0.5,
                "before": {"rect": [0, 0, 0.5, 1], "block_id": a},
                "after": {"rect": [0.5, 0, 0.5, 1], "block_id": b}}}),
                vec![term(a, "a"), term(b, "b")])]}]
        }))
    }

    #[test]
    fn edges_tolerate_float_noise_and_clamp() {
        assert_eq!(edge(0.666_666_666_666_666_6, 81), 54);
        assert_eq!(edge(0.666_666_666_666_666_7, 81), 54);
        assert_eq!(edge(-0.1, 80), 0);
        assert_eq!(edge(1.5, 80), 80);
        assert_eq!(edge(f64::NAN, 80), 0);
        assert_eq!(scale([0.0, 0.0, 0.0, 0.0], DEFAULT_GRID), Cells::default());
    }

    #[test]
    fn resize_finds_the_nearest_split_on_the_asked_side() {
        let v = nested();
        let layer = &v.windows[0].layers[0];
        // block:3 is before split:c (horizontal, ratio 0.5) under split:b
        // (vertical, after side) under split:a (horizontal, after side).
        let plan = plan_resize(
            layer,
            "block:3",
            ResizeKind::Increase,
            Some(ResizeDir::Right),
        )
        .unwrap();
        assert_eq!(
            plan,
            ResizePlan {
                vertical: false,
                before_block_id: "block:3".into(),
                after_block_id: "block:4".into(),
                ratio: 0.55,
            }
        );
        let plan = plan_resize(
            layer,
            "block:3",
            ResizeKind::Increase,
            Some(ResizeDir::Left),
        )
        .unwrap();
        assert!(!plan.vertical);
        assert_eq!(
            (plan.before_block_id.as_str(), plan.after_block_id.as_str()),
            ("block:1", "block:3")
        );
        assert!((plan.ratio - (1.0 / 3.0 - 0.05)).abs() < 1e-9);
        let plan =
            plan_resize(layer, "block:3", ResizeKind::Decrease, Some(ResizeDir::Up)).unwrap();
        assert!(plan.vertical);
        assert_eq!(plan.before_block_id, "block:2");
        assert!((plan.ratio - 0.30).abs() < 1e-9);
        assert!(
            plan_resize(
                layer,
                "block:3",
                ResizeKind::Increase,
                Some(ResizeDir::Down)
            )
            .is_none()
        );
        // No direction: the innermost split.
        let plan = plan_resize(layer, "block:4", ResizeKind::Increase, None).unwrap();
        assert!((plan.ratio - 0.45).abs() < 1e-9);
        // A lone block has nothing to resize.
        let single = single_block();
        assert!(
            plan_resize(
                &single.windows[0].layers[0],
                "block:1",
                ResizeKind::Increase,
                None
            )
            .is_none()
        );
        assert!(plan_resize(layer, "block:none", ResizeKind::Increase, None).is_none());
    }

    #[test]
    fn resize_clamps_the_ratio() {
        let mut v = horizontal_split();
        let split = v.windows[0].layers[0]
            .layout
            .as_mut()
            .unwrap()
            .split
            .as_mut()
            .unwrap();
        split.ratio = 0.93;
        let layer = &v.windows[0].layers[0];
        let plan = plan_resize(
            layer,
            "block:1",
            ResizeKind::Increase,
            Some(ResizeDir::Right),
        )
        .unwrap();
        assert_eq!(plan.ratio, RESIZE_MAX);
    }

    #[test]
    fn locate_and_tiled_anchor() {
        let v = with_floating(None, None, None);
        let place = locate(&v, "block:4").unwrap();
        assert!(!place.layer.kind.is_tiled());
        assert!(locate(&v, "block:none").is_none());
        // Focus is in the floating layer: dock beside the tiled layer's first.
        assert_eq!(tiled_anchor(place.window), Some("block:1"));
        let v = with_floating(None, None, Some("block:2"));
        assert_eq!(tiled_anchor(&v.windows[0]), Some("block:2"));
        let mut v = horizontal_split();
        v.windows[0].focused_block_id = Some("block:2".into());
        assert_eq!(tiled_anchor(&v.windows[0]), Some("block:2"));
        let mut v = single_block();
        v.windows[0].layers[0].layout = None;
        v.windows[0].layers[0].blocks.clear();
        assert_eq!(tiled_anchor(&v.windows[0]), None);
    }
}
